// internal/delivery/manager_test.go
package delivery

import (
	"context"
	"sync"
	"testing"

	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/models"
)

func newTestManager(maxConsumers int) (*ConsumerManager, *SubscriptionManager) {
	sm := NewSubscriptionManager()
	cfg := &config.ConsumerManagerConfig{
		MaxConsumers:    maxConsumers,
		StaleTimeout:    300,
		CleanupInterval: 60,
		SendBufferSize:  64,
		WriteTimeout:    5,
		ReadTimeout:     10,
		PingInterval:    30,
		PongTimeout:     5,
		MaxMessageSize:  1024,
	}
	return NewConsumerManager(cfg, sm), sm
}

func TestNewConsumerManager(t *testing.T) {
	mgr, _ := newTestManager(100)

	if mgr == nil {
		t.Fatal("manager should not be nil")
	}
	if mgr.Count() != 0 {
		t.Error("initial count should be 0")
	}
	if mgr.IsRunning() {
		t.Error("manager should not be running before Start")
	}
}

func TestConsumerManager_Start(t *testing.T) {
	mgr, _ := newTestManager(100)

	err := mgr.Start()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer mgr.Stop(context.Background())

	if !mgr.IsRunning() {
		t.Error("manager should be running after Start")
	}
}

func TestConsumerManager_Stop(t *testing.T) {
	mgr, _ := newTestManager(100)
	mgr.Start()

	err := mgr.Stop(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if mgr.IsRunning() {
		t.Error("manager should not be running after Stop")
	}
}

func TestConsumerManager_Register(t *testing.T) {
	mgr, sm := newTestManager(100)
	mgr.Start()
	defer mgr.Stop(context.Background())

	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	cfg := testConsumerConfig()
	consumer := NewConsumer("test-reg-1", serverConn, mgr, sm, cfg)

	err := mgr.Register(consumer)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if mgr.Count() != 1 {
		t.Errorf("expected 1 consumer, got %d", mgr.Count())
	}
}

func TestConsumerManager_RegisterDuplicate(t *testing.T) {
	mgr, sm := newTestManager(100)
	mgr.Start()
	defer mgr.Stop(context.Background())

	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	cfg := testConsumerConfig()
	consumer := NewConsumer("test-dup-1", serverConn, mgr, sm, cfg)

	mgr.Register(consumer)
	err := mgr.Register(consumer)
	if err != models.ErrConsumerAlreadyExists {
		t.Errorf("expected ErrConsumerAlreadyExists, got %v", err)
	}
}

func TestConsumerManager_RegisterMaxLimit(t *testing.T) {
	mgr, sm := newTestManager(1) // max 1 consumer
	mgr.Start()
	defer mgr.Stop(context.Background())

	_, serverConn1, cleanup1 := createTestWSPair(t)
	defer cleanup1()
	_, serverConn2, cleanup2 := createTestWSPair(t)
	defer cleanup2()

	cfg := testConsumerConfig()
	consumer1 := NewConsumer("test-max-1", serverConn1, mgr, sm, cfg)
	consumer2 := NewConsumer("test-max-2", serverConn2, mgr, sm, cfg)

	mgr.Register(consumer1)
	err := mgr.Register(consumer2)
	if err != models.ErrMaxConsumersReached {
		t.Errorf("expected ErrMaxConsumersReached, got %v", err)
	}
}

func TestConsumerManager_Unregister(t *testing.T) {
	mgr, sm := newTestManager(100)
	mgr.Start()
	defer mgr.Stop(context.Background())

	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	cfg := testConsumerConfig()
	consumer := NewConsumer("test-unreg", serverConn, mgr, sm, cfg)
	mgr.Register(consumer)

	err := mgr.Unregister("test-unreg")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if mgr.Count() != 0 {
		t.Errorf("expected 0 consumers, got %d", mgr.Count())
	}
}

func TestConsumerManager_UnregisterNotFound(t *testing.T) {
	mgr, _ := newTestManager(100)
	mgr.Start()
	defer mgr.Stop(context.Background())

	err := mgr.Unregister("nonexistent")
	if err != models.ErrConsumerNotFound {
		t.Errorf("expected ErrConsumerNotFound, got %v", err)
	}
}

func TestConsumerManager_Get(t *testing.T) {
	mgr, sm := newTestManager(100)
	mgr.Start()
	defer mgr.Stop(context.Background())

	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	cfg := testConsumerConfig()
	consumer := NewConsumer("test-get-1", serverConn, mgr, sm, cfg)
	mgr.Register(consumer)

	got, err := mgr.Get("test-get-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.ID != "test-get-1" {
		t.Errorf("expected ID 'test-get-1', got '%s'", got.ID)
	}
}

func TestConsumerManager_GetNotFound(t *testing.T) {
	mgr, _ := newTestManager(100)

	_, err := mgr.Get("nonexistent")
	if err != models.ErrConsumerNotFound {
		t.Errorf("expected ErrConsumerNotFound, got %v", err)
	}
}

func TestConsumerManager_GetAll(t *testing.T) {
	mgr, sm := newTestManager(100)
	mgr.Start()
	defer mgr.Stop(context.Background())

	_, s1, c1 := createTestWSPair(t)
	defer c1()
	_, s2, c2 := createTestWSPair(t)
	defer c2()

	cfg := testConsumerConfig()
	mgr.Register(NewConsumer("c1", s1, mgr, sm, cfg))
	mgr.Register(NewConsumer("c2", s2, mgr, sm, cfg))

	all := mgr.GetAll()
	if len(all) != 2 {
		t.Errorf("expected 2 consumers, got %d", len(all))
	}
}

func TestConsumerManager_GetByStream(t *testing.T) {
	mgr, sm := newTestManager(100)
	mgr.Start()
	defer mgr.Stop(context.Background())

	_, s1, c1 := createTestWSPair(t)
	defer c1()
	_, s2, c2 := createTestWSPair(t)
	defer c2()

	cfg := testConsumerConfig()
	mgr.Register(NewConsumer("c1", s1, mgr, sm, cfg))
	mgr.Register(NewConsumer("c2", s2, mgr, sm, cfg))

	sm.Subscribe("c1", "users")

	consumers := mgr.GetByStream("users")
	if len(consumers) != 1 {
		t.Errorf("expected 1 consumer for stream 'users', got %d", len(consumers))
	}
}

func TestConsumerManager_Count(t *testing.T) {
	mgr, sm := newTestManager(100)
	mgr.Start()
	defer mgr.Stop(context.Background())

	if mgr.Count() != 0 {
		t.Errorf("expected 0, got %d", mgr.Count())
	}

	_, s1, c1 := createTestWSPair(t)
	defer c1()

	cfg := testConsumerConfig()
	mgr.Register(NewConsumer("c1", s1, mgr, sm, cfg))

	if mgr.Count() != 1 {
		t.Errorf("expected 1, got %d", mgr.Count())
	}
}

func TestConsumerManager_Name(t *testing.T) {
	mgr, _ := newTestManager(100)

	if mgr.Name() != "ConsumerManager" {
		t.Errorf("expected 'ConsumerManager', got '%s'", mgr.Name())
	}
}

func TestConsumerManager_GetStats(t *testing.T) {
	mgr, sm := newTestManager(100)
	mgr.Start()
	defer mgr.Stop(context.Background())

	_, s1, c1 := createTestWSPair(t)
	defer c1()

	cfg := testConsumerConfig()
	mgr.Register(NewConsumer("c1", s1, mgr, sm, cfg))

	stats := mgr.GetStats()
	if stats.ActiveConsumers != 1 {
		t.Errorf("expected 1 active consumer, got %d", stats.ActiveConsumers)
	}
	if stats.TotalConnections != 1 {
		t.Errorf("expected 1 total connection, got %d", stats.TotalConnections)
	}
}

func TestConsumerManager_ConcurrentRegister(t *testing.T) {
	mgr, sm := newTestManager(200)
	mgr.Start()
	defer mgr.Stop(context.Background())

	var wg sync.WaitGroup
	cfg := testConsumerConfig()

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_, sConn, cleanup := createTestWSPair(t)
			defer cleanup()
			cID := "concurrent-" + string(rune('A'+id%26)) + string(rune('0'+id/26))
			consumer := NewConsumer(cID, sConn, mgr, sm, cfg)
			mgr.Register(consumer)
		}(i)
	}

	wg.Wait()
	// Should not panic or deadlock
}

func TestConsumerManager_DisconnectAll(t *testing.T) {
	mgr, sm := newTestManager(100)
	mgr.Start()

	_, s1, c1 := createTestWSPair(t)
	defer c1()
	_, s2, c2 := createTestWSPair(t)
	defer c2()

	cfg := testConsumerConfig()
	mgr.Register(NewConsumer("c1", s1, mgr, sm, cfg))
	mgr.Register(NewConsumer("c2", s2, mgr, sm, cfg))

	mgr.Stop(context.Background())

	if mgr.Count() != 0 {
		t.Errorf("expected 0 consumers after disconnectAll, got %d", mgr.Count())
	}
}

func TestConsumerManager_GetSubscriptionManager(t *testing.T) {
	mgr, sm := newTestManager(100)

	got := mgr.GetSubscriptionManager()
	if got != sm {
		t.Error("GetSubscriptionManager should return the same instance")
	}
}

func TestConsumerManager_RegisterWhenStopped(t *testing.T) {
	mgr, sm := newTestManager(100)
	// Don't start the manager

	_, s1, c1 := createTestWSPair(t)
	defer c1()

	cfg := testConsumerConfig()
	consumer := NewConsumer("c1", s1, mgr, sm, cfg)

	err := mgr.Register(consumer)
	if err != models.ErrShuttingDown {
		t.Errorf("expected ErrShuttingDown when registering to stopped manager, got %v", err)
	}
}
