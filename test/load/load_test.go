//go:build load

package load_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"streaming-platform-go/internal/broker"
	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/delivery"
	"streaming-platform-go/internal/ingestion"
	"streaming-platform-go/internal/models"
	"streaming-platform-go/internal/processor"
)

// ─── Helpers ─────────────────────────────────────────────────────────────────

func loadFreePort() int {
	l, _ := net.Listen("tcp", ":0")
	p := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return p
}

type loadServer struct {
	url         string
	eventChan   chan *models.Event
	srv         *ingestion.Server
	broker      *broker.Broker
	poolManager *processor.PoolManager
	cm          *delivery.ConsumerManager
	broadcaster *delivery.Broadcaster
}

func (ls *loadServer) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = ls.broadcaster.Shutdown(ctx)
	_ = ls.cm.Shutdown(ctx)
	_ = ls.poolManager.Shutdown(ctx)
	_ = ls.broker.Shutdown(ctx)
	_ = ls.srv.Shutdown(ctx)
}

func newLoadServer(t *testing.T) *loadServer {
	t.Helper()
	port := loadFreePort()
	eventChan := make(chan *models.Event, 50000)

	brokerCfg := &config.BrokerConfig{
		BufferSize: 10000, MaxStreams: 100,
		DefaultStreamID: "default", AutoCreate: true,
	}
	br := broker.NewBroker(brokerCfg, eventChan)
	if err := br.Start(); err != nil {
		t.Fatalf("broker start: %v", err)
	}

	// Pre-create streams used in load tests
	streams := []string{"load-a", "load-b", "load-c", "load-d", "load-e"}
	for _, s := range streams {
		_, _ = br.CreateStream(s)
	}

	filter, _ := processor.NewFilterProcessor("f", processor.FilterModeInclude, nil)
	pipeline := processor.NewPipeline(filter)
	pm := processor.NewPoolManager(processor.PoolManagerConfig{
		WorkersPerStream: 4, OutputBufferSize: 5000, AutoCreatePools: true,
	}, br, pipeline)
	if err := pm.Start(); err != nil {
		t.Fatalf("pool manager start: %v", err)
	}

	sm := delivery.NewSubscriptionManager()
	cmCfg := &config.ConsumerManagerConfig{
		MaxConsumers: 200, StaleTimeout: 60, CleanupInterval: 30,
		SendBufferSize: 256, WriteTimeout: 5, ReadTimeout: 10,
		PingInterval: 30, PongTimeout: 5, MaxMessageSize: 65536,
	}
	cm := delivery.NewConsumerManager(cmCfg, sm)
	if err := cm.Start(); err != nil {
		t.Fatalf("consumer manager start: %v", err)
	}

	bcastCfg := &config.BroadcasterConfig{
		DeliveryTimeout: 2, MaxRetries: 1, RetryDelay: 1, DropOnFull: true, StatsInterval: 5,
	}
	bc := delivery.NewBroadcaster(cm, sm, bcastCfg)
	for sid, ch := range pm.GetAllOutputChannels() {
		bc.AddStream(sid, ch)
	}
	if err := bc.Start(); err != nil {
		t.Fatalf("broadcaster start: %v", err)
	}

	srvCfg := &config.ServerConfig{Port: port, ReadTimeout: 10, WriteTimeout: 10, MaxRequestSize: 1048576}
	srv := ingestion.NewServer(srvCfg, eventChan)
	go func() { _ = srv.Start() }()

	ls := &loadServer{
		url:         fmt.Sprintf("http://localhost:%d", port),
		eventChan:   eventChan,
		srv:         srv,
		broker:      br,
		poolManager: pm,
		cm:          cm,
		broadcaster: bc,
	}

	waitLoadReady(ls.url+"/health", 5*time.Second)
	return ls
}

func waitLoadReady(url string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url) //nolint:gosec
		if err == nil {
			resp.Body.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type loadResult struct {
	accepted   int64
	rejected   int64
	errors     int64
	latencies  []time.Duration
	mu         sync.Mutex
	start      time.Time
	end        time.Time
}

func (r *loadResult) record(lat time.Duration, accepted bool) {
	if accepted {
		atomic.AddInt64(&r.accepted, 1)
	} else {
		atomic.AddInt64(&r.rejected, 1)
	}
	r.mu.Lock()
	r.latencies = append(r.latencies, lat)
	r.mu.Unlock()
}

func (r *loadResult) throughput() float64 {
	dur := r.end.Sub(r.start).Seconds()
	if dur == 0 {
		return 0
	}
	return float64(r.accepted) / dur
}

func (r *loadResult) percentile(p float64) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.latencies) == 0 {
		return 0
	}
	// Simple sort-based percentile
	sorted := make([]time.Duration, len(r.latencies))
	copy(sorted, r.latencies)
	for i := 1; i < len(sorted); i++ {
		for j := i; j > 0 && sorted[j] < sorted[j-1]; j-- {
			sorted[j], sorted[j-1] = sorted[j-1], sorted[j]
		}
	}
	idx := int(float64(len(sorted)) * p)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

var loadStreams = []string{"load-a", "load-b", "load-c", "load-d", "load-e"}

func makeLoadEvent(streamID string, seq int) []byte {
	e := map[string]interface{}{
		"type":      "load.event",
		"stream_id": streamID,
		"payload":   map[string]interface{}{"seq": seq, "ts": time.Now().UnixNano()},
	}
	b, _ := json.Marshal(e)
	return b
}

func sendLoadEvent(client *http.Client, url string, body []byte, result *loadResult) {
	start := time.Now()
	resp, err := client.Post(url+"/events", "application/json", bytes.NewReader(body)) //nolint:gosec
	lat := time.Since(start)
	if err != nil {
		atomic.AddInt64(&result.errors, 1)
		return
	}
	defer resp.Body.Close()
	result.record(lat, resp.StatusCode == http.StatusAccepted)
}

// ─── Tests ───────────────────────────────────────────────────────────────────

// TestLoad_SustainedThroughput runs 1,000 events/sec for 10 seconds.
// (Scaled down from 10K/s for CI compatibility; tune upward for dedicated load hardware.)
func TestLoad_SustainedThroughput(t *testing.T) {
	ls := newLoadServer(t)
	defer ls.Close()

	const targetRPS = 1000
	const duration = 10 * time.Second
	const workers = 20

	result := &loadResult{}
	result.start = time.Now()

	ticker := time.NewTicker(time.Second / targetRPS)
	defer ticker.Stop()

	sem := make(chan struct{}, workers)
	deadline := time.After(duration)
	client := &http.Client{Timeout: 2 * time.Second}
	seq := 0

loop:
	for {
		select {
		case <-deadline:
			break loop
		case <-ticker.C:
			sem <- struct{}{}
			body := makeLoadEvent(loadStreams[seq%len(loadStreams)], seq)
			seq++
			go func(b []byte) {
				defer func() { <-sem }()
				sendLoadEvent(client, ls.url, b, result)
			}(body)
		}
	}

	// Drain in-flight
	for len(sem) > 0 {
		time.Sleep(10 * time.Millisecond)
	}
	result.end = time.Now()

	throughput := result.throughput()
	p50 := result.percentile(0.50)
	p95 := result.percentile(0.95)
	errorRate := float64(result.errors) / float64(result.accepted+result.rejected+result.errors+1)

	t.Logf("Sustained Load Results:")
	t.Logf("  Accepted:   %d", result.accepted)
	t.Logf("  Rejected:   %d  (backpressure)", result.rejected)
	t.Logf("  Errors:     %d", result.errors)
	t.Logf("  Throughput: %.1f evt/s", throughput)
	t.Logf("  Latency p50: %v  p95: %v", p50, p95)
	t.Logf("  Error rate:  %.4f%%", errorRate*100)

	// Assertions: accept at least 80% of target, p95 < 100ms, errors < 1%
	if throughput < float64(targetRPS)*0.80 {
		t.Errorf("throughput %.1f below 80%% of target %d", throughput, targetRPS)
	}
	if p95 > 100*time.Millisecond {
		t.Errorf("p95 latency %v exceeds 100ms", p95)
	}
	if errorRate > 0.01 {
		t.Errorf("error rate %.4f%% exceeds 1%%", errorRate*100)
	}
}

// TestLoad_BurstTraffic sends 5,000 events as fast as possible in 5 seconds.
func TestLoad_BurstTraffic(t *testing.T) {
	ls := newLoadServer(t)
	defer ls.Close()

	const total = 5000
	const workers = 100

	result := &loadResult{}
	result.start = time.Now()

	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup

	client := &http.Client{Timeout: 5 * time.Second}

	for i := 0; i < total; i++ {
		sem <- struct{}{}
		wg.Add(1)
		body := makeLoadEvent(loadStreams[i%len(loadStreams)], i)
		go func(b []byte) {
			defer wg.Done()
			defer func() { <-sem }()
			sendLoadEvent(client, ls.url, b, result)
		}(body)
	}

	wg.Wait()
	result.end = time.Now()

	accepted := result.accepted
	errors := result.errors
	dur := result.end.Sub(result.start)

	t.Logf("Burst Traffic Results:")
	t.Logf("  Total sent: %d", total)
	t.Logf("  Accepted:   %d", accepted)
	t.Logf("  Rejected:   %d  (backpressure - expected)", result.rejected)
	t.Logf("  Errors:     %d  (connection errors - unexpected)", errors)
	t.Logf("  Duration:   %v", dur)
	t.Logf("  Throughput: %.0f evt/s", float64(total)/dur.Seconds())

	// Server must not crash; > 50% should be accepted or cleanly rejected
	cleanHandled := accepted + result.rejected
	if cleanHandled < int64(total/2) {
		t.Errorf("only %d/%d events cleanly handled (accepted+rejected)", cleanHandled, total)
	}
	// Connection-level errors should be near zero
	if errors > int64(total/100) {
		t.Errorf("too many connection errors: %d", errors)
	}
}

// TestLoad_ConcurrentConnections sends events from many concurrent goroutines.
func TestLoad_ConcurrentConnections(t *testing.T) {
	ls := newLoadServer(t)
	defer ls.Close()

	const goroutines = 50
	const eventsPerGoroutine = 100

	result := &loadResult{}
	result.start = time.Now()

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			client := &http.Client{Timeout: 5 * time.Second}
			stream := loadStreams[gid%len(loadStreams)]
			for i := 0; i < eventsPerGoroutine; i++ {
				body := makeLoadEvent(stream, gid*eventsPerGoroutine+i)
				sendLoadEvent(client, ls.url, body, result)
			}
		}(g)
	}

	wg.Wait()
	result.end = time.Now()

	total := goroutines * eventsPerGoroutine
	t.Logf("Concurrent Connections Results:")
	t.Logf("  Goroutines: %d × %d events = %d total", goroutines, eventsPerGoroutine, total)
	t.Logf("  Accepted:   %d", result.accepted)
	t.Logf("  Rejected:   %d", result.rejected)
	t.Logf("  Errors:     %d", result.errors)

	if result.errors > int64(total/50) {
		t.Errorf("too many errors: %d", result.errors)
	}
}

// TestLoad_ManyStreams tests routing across many different streams.
func TestLoad_ManyStreams(t *testing.T) {
	ls := newLoadServer(t)
	defer ls.Close()

	const numStreams = 30
	const eventsPerStream = 50

	result := &loadResult{}
	result.start = time.Now()

	client := &http.Client{Timeout: 5 * time.Second}
	var wg sync.WaitGroup

	for s := 0; s < numStreams; s++ {
		streamID := fmt.Sprintf("stream-%02d", s)
		wg.Add(1)
		go func(sid string) {
			defer wg.Done()
			for i := 0; i < eventsPerStream; i++ {
				body := makeLoadEvent(sid, i)
				sendLoadEvent(client, ls.url, body, result)
			}
		}(streamID)
	}

	wg.Wait()
	result.end = time.Now()

	brokerStats := ls.broker.GetStats()
	t.Logf("Many Streams Results:")
	t.Logf("  Streams:    %d", numStreams)
	t.Logf("  Accepted:   %d", result.accepted)
	t.Logf("  Errors:     %d", result.errors)
	t.Logf("  Broker streams: %v", brokerStats["stream_count"])

	if result.errors > int64(numStreams) {
		t.Errorf("too many errors across stream creation: %d", result.errors)
	}
}

// TestLoad_LargePayload tests events with larger-than-average payloads.
func TestLoad_LargePayload(t *testing.T) {
	ls := newLoadServer(t)
	defer ls.Close()

	// Build ~5KB payload
	data := make([]byte, 5000)
	rand.Read(data) //nolint:gosec
	bigPayload := map[string]interface{}{
		"type":      "load.large",
		"stream_id": "load-a",
		"payload": map[string]interface{}{
			"data":  fmt.Sprintf("%x", data[:100]),
			"items": make([]interface{}, 20),
		},
	}
	body, _ := json.Marshal(bigPayload)

	result := &loadResult{}
	result.start = time.Now()

	client := &http.Client{Timeout: 5 * time.Second}
	const count = 200
	var wg sync.WaitGroup

	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sendLoadEvent(client, ls.url, body, result)
		}()
	}
	wg.Wait()
	result.end = time.Now()

	t.Logf("Large Payload Results:")
	t.Logf("  Payload size: ~%d bytes", len(body))
	t.Logf("  Accepted: %d / %d", result.accepted, count)
	t.Logf("  p95 latency: %v", result.percentile(0.95))

	if result.errors > int64(count/10) {
		t.Errorf("too many errors: %d", result.errors)
	}
}
