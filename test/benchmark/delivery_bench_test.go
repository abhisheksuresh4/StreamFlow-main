package benchmark_test

import (
	"strconv"
	"testing"
	"time"

	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/delivery"
	"streaming-platform-go/internal/models"
)

func newBenchDelivery(b *testing.B) (*delivery.ConsumerManager, *delivery.SubscriptionManager) {
	b.Helper()
	cfg := &config.ConsumerManagerConfig{
		MaxConsumers:    1000,
		StaleTimeout:    300,
		CleanupInterval: 60,
		SendBufferSize:  256,
		WriteTimeout:    10,
		ReadTimeout:     60,
		PingInterval:    30,
		PongTimeout:     10,
		MaxMessageSize:  65536,
	}
	subMgr := delivery.NewSubscriptionManager()
	mgr := delivery.NewConsumerManager(cfg, subMgr)
	if err := mgr.Start(); err != nil {
		b.Fatalf("consumer manager start: %v", err)
	}
	b.Cleanup(func() {
		mgr.Shutdown(nil) //nolint:errcheck
	})
	return mgr, subMgr
}

func BenchmarkSubscriptionManager_Subscribe(b *testing.B) {
	subMgr := delivery.NewSubscriptionManager()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		consumerID := "bench-consumer-" + strconv.Itoa(i)
		streamID := "stream-" + strconv.Itoa(i%10)
		_ = subMgr.Subscribe(consumerID, streamID)
	}
}

func BenchmarkSubscriptionManager_GetConsumers(b *testing.B) {
	subMgr := delivery.NewSubscriptionManager()

	// Pre-populate subscriptions
	for i := 0; i < 100; i++ {
		_ = subMgr.Subscribe("consumer-"+strconv.Itoa(i), "bench-stream")
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = subMgr.GetConsumersForStream("bench-stream")
	}
}

func BenchmarkSubscriptionManager_Unsubscribe(b *testing.B) {
	subMgr := delivery.NewSubscriptionManager()

	// Pre-populate
	for i := 0; i < b.N; i++ {
		_ = subMgr.Subscribe("consumer-"+strconv.Itoa(i), "unsub-stream")
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		subMgr.Unsubscribe("consumer-"+strconv.Itoa(i), "unsub-stream")
	}
}

func BenchmarkEventMessageSerialize(b *testing.B) {
	event := &models.Event{
		ID:        "msg-bench-id",
		Type:      "bench.msg",
		StreamID:  "bench",
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"key": "value", "num": 42},
	}

	msg := delivery.NewEventMessage(event)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, _ = delivery.Serialize(msg)
	}
}

func BenchmarkConsumerManagerCount(b *testing.B) {
	mgr, _ := newBenchDelivery(b)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = mgr.Count()
	}
}

func BenchmarkConsumerManagerGetStats(b *testing.B) {
	mgr, _ := newBenchDelivery(b)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = mgr.GetStats()
	}
}
