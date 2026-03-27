package benchmark_test

import (
	"context"
	"testing"
	"time"

	"streaming-platform-go/internal/broker"
	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/models"
)

func benchBrokerConfig() *config.BrokerConfig {
	return &config.BrokerConfig{
		BufferSize:      10000,
		MaxStreams:      200,
		DefaultStreamID: "default",
		AutoCreate:      true,
	}
}

func benchBroker(b *testing.B) (*broker.Broker, chan *models.Event, func()) {
	b.Helper()
	inputChan := make(chan *models.Event, 10000)
	br := broker.NewBroker(benchBrokerConfig(), inputChan)
	if err := br.Start(); err != nil {
		b.Fatalf("broker start: %v", err)
	}
	return br, inputChan, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = br.Shutdown(ctx)
		close(inputChan)
	}
}

func benchEvent(streamID string) *models.Event {
	return &models.Event{
		ID:        "bench-id",
		Type:      "bench.event",
		StreamID:  streamID,
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"key": "value"},
	}
}

// BenchmarkEventRouting measures end-to-end event routing through the broker.
func BenchmarkEventRouting(b *testing.B) {
	br, inputChan, cleanup := benchBroker(b)
	defer cleanup()

	// Pre-create stream so routing doesn't pay stream creation cost
	if _, err := br.CreateStream("bench"); err != nil {
		b.Fatalf("create stream: %v", err)
	}

	event := benchEvent("bench")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		inputChan <- event
	}

	// Drain remaining
	time.Sleep(10 * time.Millisecond)
}

// BenchmarkEventRouting_Parallel measures routing from multiple producers.
func BenchmarkEventRouting_Parallel(b *testing.B) {
	_, inputChan, cleanup := benchBroker(b)
	defer cleanup()

	event := benchEvent("bench")

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			select {
			case inputChan <- event:
			default:
			}
		}
	})
}

// BenchmarkStreamCreation measures creating new streams.
func BenchmarkStreamCreation(b *testing.B) {
	br, inputChan, cleanup := benchBroker(b)
	defer cleanup()
	_ = inputChan

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		id := "stream-" + string(rune('a'+i%26)) + "-bench"
		_, _ = br.CreateStream(id)
	}
}

// BenchmarkStreamLookup measures getting an existing stream.
func BenchmarkStreamLookup(b *testing.B) {
	br, inputChan, cleanup := benchBroker(b)
	defer cleanup()
	_ = inputChan

	if _, err := br.CreateStream("lookup-bench"); err != nil {
		b.Fatalf("create stream: %v", err)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, _ = br.GetStream("lookup-bench")
	}
}

// BenchmarkStreamExists is like StreamLookup but for the bool check.
func BenchmarkStreamExists(b *testing.B) {
	br, inputChan, cleanup := benchBroker(b)
	defer cleanup()
	_ = inputChan

	if _, err := br.CreateStream("exists-bench"); err != nil {
		b.Fatalf("create stream: %v", err)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = br.StreamExists("exists-bench")
	}
}

// BenchmarkBrokerGetStats measures the GetStats() call overhead.
func BenchmarkBrokerGetStats(b *testing.B) {
	br, inputChan, cleanup := benchBroker(b)
	defer cleanup()
	_ = inputChan

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = br.GetStats()
	}
}
