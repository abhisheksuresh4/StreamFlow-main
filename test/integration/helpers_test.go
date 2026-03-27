//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"streaming-platform-go/internal/backpressure"
	"streaming-platform-go/internal/broker"
	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/delivery"
	"streaming-platform-go/internal/ingestion"
	"streaming-platform-go/internal/models"
	"streaming-platform-go/internal/processor"

	"github.com/gorilla/websocket"
)

// TestServer holds all components needed for integration tests.
type TestServer struct {
	Config      *config.Config
	Server      *ingestion.Server
	Broker      *broker.Broker
	Processor   *processor.PoolManager
	SubManager  *delivery.SubscriptionManager
	Delivery    *delivery.ConsumerManager
	Broadcaster *delivery.Broadcaster
	BPManager   *backpressure.BackpressureManager
	EventChan   chan *models.Event
	BaseURL     string
	WSURL       string
	port        int
	t           *testing.T
}

// setupTestServer creates and starts a full test server with all components wired.
func setupTestServer(t *testing.T) *TestServer {
	t.Helper()
	port := getFreePort(t)
	cfg := buildTestConfig(port)

	eventChan := make(chan *models.Event, cfg.Broker.BufferSize)

	bpConfig := &backpressure.BackpressureConfig{
		Enabled:          false,
		Strategy:         "reject",
		MaxBufferPercent: 0.90,
		CheckIntervalMs:  100,
		BlockTimeout:     500 * time.Millisecond,
		Thresholds:       backpressure.NewPressureThresholds(0.50, 0.70, 0.80, 0.90),
		CircuitBreaker: backpressure.CircuitBreakerConfig{
			FailureThreshold:    10,
			SuccessThreshold:    3,
			Timeout:             5 * time.Second,
			HalfOpenMaxRequests: 3,
		},
		RateLimiter: backpressure.RateLimiterConfig{
			Name:    "global",
			Rate:    100000,
			Burst:   10000,
			Enabled: false,
		},
		ClientRateLimiter: backpressure.RateLimiterConfig{
			Name:    "client",
			Rate:    10000,
			Burst:   1000,
			Enabled: false,
		},
		LoadShedder: backpressure.LoadShedderConfig{
			Name:            "default",
			Enabled:         false,
			ShedPolicy:      backpressure.DefaultShedPolicy(),
			DefaultPriority: backpressure.ParseEventPriority("medium"),
		},
	}
	bpManager := backpressure.NewBackpressureManager(bpConfig)
	if err := bpManager.Start(); err != nil {
		t.Fatalf("failed to start backpressure manager: %v", err)
	}

	server := ingestion.NewServer(&cfg.Server, eventChan)

	streamBroker := broker.NewBroker(&cfg.Broker, eventChan)
	if err := streamBroker.Start(); err != nil {
		t.Fatalf("failed to start broker: %v", err)
	}

	filterProc, err := processor.NewFilterProcessor(
		"filter_test",
		processor.FilterModeInclude,
		[]processor.FilterRule{},
	)
	if err != nil {
		t.Fatalf("failed to create filter processor: %v", err)
	}
	enricherProc := processor.NewEnricherProcessor(
		"enricher_test",
		[]processor.EnrichRule{
			{Type: processor.EnrichAddTimestamp, Field: "processed_at"},
			{Type: processor.EnrichAddServerID, Field: "server_id"},
		},
	)
	pipeline := processor.NewPipeline(filterProc, enricherProc)

	poolMgr := processor.NewPoolManager(
		processor.PoolManagerConfig{
			WorkersPerStream: 2,
			OutputBufferSize: 50,
			AutoCreatePools:  true,
		},
		streamBroker,
		pipeline,
	)
	if err := poolMgr.Start(); err != nil {
		t.Fatalf("failed to start pool manager: %v", err)
	}

	subMgr := delivery.NewSubscriptionManager()
	consumerMgr := delivery.NewConsumerManager(&cfg.Delivery.Consumer, subMgr)
	if err := consumerMgr.Start(); err != nil {
		t.Fatalf("failed to start consumer manager: %v", err)
	}

	wsHandler := delivery.NewWebSocketHandler(consumerMgr, streamBroker, &cfg.Delivery.WebSocket)
	server.RegisterHandler("/ws", wsHandler)

	broadcaster := delivery.NewBroadcaster(consumerMgr, subMgr, &cfg.Delivery.Broadcaster)
	if err := broadcaster.Start(); err != nil {
		t.Fatalf("failed to start broadcaster: %v", err)
	}

	go func() {
		server.Start() //nolint:errcheck
	}()

	baseURL := fmt.Sprintf("http://localhost:%d", port)
	wsURL := fmt.Sprintf("ws://localhost:%d/ws", port)

	ts := &TestServer{
		Config:      cfg,
		Server:      server,
		Broker:      streamBroker,
		Processor:   poolMgr,
		SubManager:  subMgr,
		Delivery:    consumerMgr,
		Broadcaster: broadcaster,
		BPManager:   bpManager,
		EventChan:   eventChan,
		BaseURL:     baseURL,
		WSURL:       wsURL,
		port:        port,
		t:           t,
	}

	waitForServer(t, baseURL)
	return ts
}

// teardownTestServer shuts down all components cleanly.
func teardownTestServer(ts *TestServer) {
	ts.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ts.Broadcaster.Shutdown(ctx)  //nolint:errcheck
	ts.Delivery.Shutdown(ctx)     //nolint:errcheck
	ts.Processor.Shutdown(ctx)    //nolint:errcheck
	ts.Broker.Shutdown(ctx)       //nolint:errcheck
	ts.Server.Shutdown(ctx)       //nolint:errcheck
	ts.BPManager.Shutdown(ctx)    //nolint:errcheck
}

// setupStream ensures a stream exists in the broker and its output channel is wired
// to the broadcaster.
func setupStream(ts *TestServer, streamID string) {
	ts.t.Helper()
	if !ts.Broker.StreamExists(streamID) {
		if _, err := ts.Broker.CreateStream(streamID); err != nil {
			ts.t.Fatalf("failed to create stream %q: %v", streamID, err)
		}
	}
	// Wait for pool manager to create a worker pool for this stream.
	waitForCondition(func() bool {
		channels := ts.Processor.GetAllOutputChannels()
		_, ok := channels[streamID]
		return ok
	}, 2*time.Second)
	// Wire any new output channels to the broadcaster.
	rewireBroadcaster(ts)
}

// rewireBroadcaster connects all current pool manager output channels to broadcaster.
func rewireBroadcaster(ts *TestServer) {
	channels := ts.Processor.GetAllOutputChannels()
	for sid, ch := range channels {
		ts.Broadcaster.AddStream(sid, ch)
	}
}

// sendEvent sends a single event to the test server via HTTP POST.
func sendEvent(ts *TestServer, eventType, streamID string, payload map[string]interface{}) (*http.Response, error) {
	if payload == nil {
		payload = map[string]interface{}{"test": true}
	}
	body := map[string]interface{}{
		"type":      eventType,
		"stream_id": streamID,
		"payload":   payload,
	}
	data, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal event: %w", err)
	}
	return http.Post(ts.BaseURL+"/events", "application/json", bytes.NewReader(data))
}

// sendRawBody sends pre-encoded JSON to /events.
func sendRawBody(ts *TestServer, body []byte) (*http.Response, error) {
	return http.Post(ts.BaseURL+"/events", "application/json", bytes.NewReader(body))
}

// connectWebSocket connects to the WebSocket endpoint and subscribes to streams.
func connectWebSocket(ts *TestServer, streams []string) (*websocket.Conn, *http.Response, error) {
	url := ts.WSURL
	if len(streams) > 0 {
		url += "?streams="
		for i, s := range streams {
			if i > 0 {
				url += ","
			}
			url += s
		}
	}
	return websocket.DefaultDialer.Dial(url, nil)
}

// waitForWSEvent reads from a WebSocket connection until an event-shaped message arrives.
func waitForWSEvent(conn *websocket.Conn, timeout time.Duration) (map[string]interface{}, error) {
	conn.SetReadDeadline(time.Now().Add(timeout))
	defer conn.SetReadDeadline(time.Time{}) //nolint:errcheck

	for {
		msgType, data, err := conn.ReadMessage()
		if err != nil {
			return nil, fmt.Errorf("websocket read: %w", err)
		}
		if msgType != websocket.TextMessage {
			continue
		}
		var msg map[string]interface{}
		if err := json.Unmarshal(data, &msg); err != nil {
			continue
		}
		// Accept message if it has an event-like shape.
		if _, ok := msg["type"]; ok {
			return msg, nil
		}
		if _, ok := msg["event"]; ok {
			return msg, nil
		}
	}
}

// assertStatus fails the test if the response status code doesn't match expected.
func assertStatus(t *testing.T, resp *http.Response, expected int) {
	t.Helper()
	if resp == nil {
		t.Errorf("expected HTTP %d but got nil response", expected)
		return
	}
	if resp.StatusCode != expected {
		t.Errorf("expected HTTP %d, got %d", expected, resp.StatusCode)
	}
}

// waitForCondition polls fn every 10ms until it returns true or timeout elapses.
func waitForCondition(fn func() bool, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// waitForServer polls GET /health until 200 OK or the timeout elapses.
func waitForServer(t *testing.T, baseURL string) {
	t.Helper()
	client := &http.Client{Timeout: 500 * time.Millisecond}
	if !waitForCondition(func() bool {
		resp, err := client.Get(baseURL + "/health")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 5*time.Second) {
		t.Fatalf("server at %s did not become ready within 5s", baseURL)
	}
}

// getFreePort finds a free TCP port on localhost.
func getFreePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatalf("failed to find free port: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port
}

// buildTestConfig returns a minimal config for integration tests.
func buildTestConfig(port int) *config.Config {
	return &config.Config{
		Server: config.ServerConfig{
			Port:           port,
			ReadTimeout:    5,
			WriteTimeout:   5,
			MaxRequestSize: 1048576,
		},
		Broker: config.BrokerConfig{
			BufferSize:      100,
			MaxStreams:       50,
			DefaultStreamID: "default",
			AutoCreate:      true,
		},
		Workers: config.WorkerConfig{
			PoolSize:  2,
			QueueSize: 50,
		},
		Metrics: config.MetricsConfig{Enabled: false},
		Backpressure: config.BackpressureConfig{
			Enabled:          false,
			Strategy:         "reject",
			MaxBufferPercent: 0.90,
			CheckIntervalMs:  100,
			BlockTimeoutMs:   500,
			Thresholds: config.BackpressureThresholdsCfg{
				Low: 0.50, Medium: 0.70, High: 0.80, Critical: 0.90,
			},
			CircuitBreaker: config.CircuitBreakerCfg{
				FailureThreshold: 10, SuccessThreshold: 3,
				TimeoutSeconds: 5, HalfOpenMaxRequests: 3,
			},
			RateLimiter: config.RateLimiterCfg{
				Enabled: false, Rate: 100000, Burst: 10000,
			},
			ClientRateLimiter: config.ClientRateLimiterCfg{
				Enabled: false, Rate: 10000, Burst: 1000,
				MaxClients: 100, CleanupIntervalSeconds: 60,
			},
			LoadShedder: config.LoadShedderCfg{
				Enabled: false, DefaultPriority: "medium",
			},
		},
		Logging: config.LoggingConfig{Level: "error", Format: "text"},
		Shutdown: config.ShutdownConfig{
			TimeoutSeconds:          5,
			ComponentTimeoutSeconds: 3,
			DrainTimeoutSeconds:     3,
			ForceExitTimeoutSeconds: 2,
			Drain: config.ShutdownDrainCfg{PollIntervalMs: 50},
			Components: config.ShutdownComponentsCfg{
				HTTPServer:   config.ShutdownComponentCfg{TimeoutSeconds: 2, Critical: true},
				Broker:       config.ShutdownComponentCfg{TimeoutSeconds: 3, Critical: true},
				Processor:    config.ShutdownComponentCfg{TimeoutSeconds: 3},
				Delivery:     config.ShutdownComponentCfg{TimeoutSeconds: 2},
				Metrics:      config.ShutdownComponentCfg{TimeoutSeconds: 1},
				Backpressure: config.ShutdownComponentCfg{TimeoutSeconds: 1},
				Analytics:    config.ShutdownComponentCfg{TimeoutSeconds: 2},
			},
		},
		Delivery: config.DeliveryConfig{
			WebSocket: config.WebSocketConfig{
				ReadBufferSize:   1024,
				WriteBufferSize:  1024,
				AllowedOrigins:   []string{"*"},
				AllowAllOrigins:  true,
				HandshakeTimeout: 5,
			},
			Consumer: config.ConsumerManagerConfig{
				MaxConsumers:    50,
				StaleTimeout:    30,
				CleanupInterval: 10,
				SendBufferSize:  64,
				WriteTimeout:    5,
				ReadTimeout:     30,
				PingInterval:    15,
				PongTimeout:     5,
				MaxMessageSize:  65536,
			},
			Broadcaster: config.BroadcasterConfig{
				DeliveryTimeout: 2,
				MaxRetries:      1,
				RetryDelay:      0,
				DropOnFull:      true,
				StatsInterval:   5,
			},
		},
		Analytics: config.AnalyticsConfig{Enabled: false},
	}
}
