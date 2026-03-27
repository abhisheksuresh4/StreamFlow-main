package benchmark_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/ingestion"
	"streaming-platform-go/internal/models"
)

// findBenchPort returns an available TCP port.
func findBenchPort() int {
	l, _ := net.Listen("tcp", ":0")
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port
}

// benchServer sets up a minimal ingestion server and returns its base URL and a cleanup func.
func benchServer(b *testing.B) (string, func()) {
	b.Helper()
	port := findBenchPort()
	eventChan := make(chan *models.Event, 10000)

	cfg := &config.ServerConfig{
		Port:           port,
		ReadTimeout:    10,
		WriteTimeout:   10,
		MaxRequestSize: 1048576,
	}
	srv := ingestion.NewServer(cfg, eventChan)
	go func() {
		_ = srv.Start()
	}()

	// Drain event channel so it never fills
	go func() {
		for range eventChan {
		}
	}()

	url := fmt.Sprintf("http://localhost:%d", port)
	waitBenchReady(url+"/health", 5*time.Second)

	return url, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		close(eventChan)
	}
}

func waitBenchReady(url string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url) //nolint:gosec
		if err == nil {
			resp.Body.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func benchEventBody() []byte {
	e := map[string]interface{}{
		"type":      "bench.event",
		"stream_id": "bench",
		"payload":   map[string]interface{}{"key": "value", "seq": 1},
	}
	b, _ := json.Marshal(e)
	return b
}

// BenchmarkEventIngestion measures single-goroutine ingestion throughput.
func BenchmarkEventIngestion(b *testing.B) {
	url, cleanup := benchServer(b)
	defer cleanup()

	body := benchEventBody()
	client := &http.Client{Timeout: 5 * time.Second}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		resp, err := client.Post(url+"/events", "application/json", bytes.NewReader(body)) //nolint:gosec
		if err != nil {
			b.Fatalf("request failed: %v", err)
		}
		resp.Body.Close()
	}
}

// BenchmarkEventIngestion_Parallel measures ingestion under parallel concurrency.
func BenchmarkEventIngestion_Parallel(b *testing.B) {
	url, cleanup := benchServer(b)
	defer cleanup()

	body := benchEventBody()

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		client := &http.Client{Timeout: 5 * time.Second}
		for pb.Next() {
			resp, err := client.Post(url+"/events", "application/json", bytes.NewReader(body)) //nolint:gosec
			if err != nil {
				b.Errorf("request failed: %v", err)
				return
			}
			resp.Body.Close()
		}
	})
}

// BenchmarkEventValidation measures models.Event validation in isolation.
func BenchmarkEventValidation(b *testing.B) {
	e := &models.Event{
		ID:        "bench-id",
		Type:      "bench.event",
		StreamID:  "bench",
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"key": "value"},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = e.Validate()
	}
}

// BenchmarkEventClone measures Event.Clone() overhead.
func BenchmarkEventClone(b *testing.B) {
	e := &models.Event{
		ID:        "bench-id",
		Type:      "bench.event",
		StreamID:  "bench",
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"key": "value", "num": 42},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = e.Clone()
	}
}

// BenchmarkJSONMarshalEvent measures JSON marshalling of an Event.
func BenchmarkJSONMarshalEvent(b *testing.B) {
	e := &models.Event{
		ID:        "bench-id",
		Type:      "bench.event",
		StreamID:  "bench",
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"key": "value", "num": 42},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, _ = json.Marshal(e)
	}
}

// BenchmarkJSONUnmarshalEvent measures JSON unmarshalling into an Event.
func BenchmarkJSONUnmarshalEvent(b *testing.B) {
	body := []byte(`{"type":"bench.event","stream_id":"bench","payload":{"key":"value"}}`)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		var e models.Event
		_ = json.Unmarshal(body, &e)
	}
}
