// internal/delivery/subscription_test.go
package delivery

import (
	"sync"
	"testing"
)

func TestNewSubscriptionManager(t *testing.T) {
	sm := NewSubscriptionManager()
	if sm == nil {
		t.Fatal("subscription manager should not be nil")
	}
	if sm.GetSubscriptionCount() != 0 {
		t.Error("initial subscription count should be 0")
	}
}

func TestSubscribe(t *testing.T) {
	sm := NewSubscriptionManager()

	err := sm.Subscribe("consumer-1", "users")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !sm.IsSubscribed("consumer-1", "users") {
		t.Error("consumer-1 should be subscribed to users")
	}
	if sm.GetSubscriptionCount() != 1 {
		t.Errorf("expected 1 subscription, got %d", sm.GetSubscriptionCount())
	}
}

func TestSubscribeDuplicate(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("consumer-1", "users")
	sm.Subscribe("consumer-1", "users") // duplicate

	if sm.GetSubscriptionCount() != 1 {
		t.Errorf("duplicate subscribe should be idempotent, got %d subscriptions", sm.GetSubscriptionCount())
	}
}

func TestUnsubscribe(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("consumer-1", "users")
	err := sm.Unsubscribe("consumer-1", "users")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if sm.IsSubscribed("consumer-1", "users") {
		t.Error("consumer-1 should not be subscribed to users after unsubscribe")
	}
	if sm.GetSubscriptionCount() != 0 {
		t.Errorf("expected 0 subscriptions, got %d", sm.GetSubscriptionCount())
	}
}

func TestUnsubscribeNotFound(t *testing.T) {
	sm := NewSubscriptionManager()

	err := sm.Unsubscribe("consumer-1", "users")
	if err != nil {
		t.Errorf("unsubscribe for non-existent should not error: %v", err)
	}
}

func TestUnsubscribeAll(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("consumer-1", "users")
	sm.Subscribe("consumer-1", "orders")
	sm.Subscribe("consumer-1", "payments")

	sm.UnsubscribeAll("consumer-1")

	if sm.GetSubscriptionCount() != 0 {
		t.Errorf("expected 0 subscriptions after UnsubscribeAll, got %d", sm.GetSubscriptionCount())
	}
	if sm.GetConsumerCount() != 0 {
		t.Errorf("expected 0 consumers after UnsubscribeAll, got %d", sm.GetConsumerCount())
	}
}

func TestGetConsumersForStream(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("consumer-1", "users")
	sm.Subscribe("consumer-2", "users")
	sm.Subscribe("consumer-3", "orders")

	consumers := sm.GetConsumersForStream("users")
	if len(consumers) != 2 {
		t.Errorf("expected 2 consumers for stream 'users', got %d", len(consumers))
	}
}

func TestGetStreamsForConsumer(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("consumer-1", "users")
	sm.Subscribe("consumer-1", "orders")

	streams := sm.GetStreamsForConsumer("consumer-1")
	if len(streams) != 2 {
		t.Errorf("expected 2 streams for consumer-1, got %d", len(streams))
	}
}

func TestIsSubscribed(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("consumer-1", "users")

	if !sm.IsSubscribed("consumer-1", "users") {
		t.Error("should be subscribed")
	}
	if sm.IsSubscribed("consumer-1", "orders") {
		t.Error("should not be subscribed to orders")
	}
	if sm.IsSubscribed("consumer-2", "users") {
		t.Error("consumer-2 should not be subscribed")
	}
}

func TestHasSubscribers(t *testing.T) {
	sm := NewSubscriptionManager()

	if sm.HasSubscribers("users") {
		t.Error("users should not have subscribers initially")
	}

	sm.Subscribe("consumer-1", "users")

	if !sm.HasSubscribers("users") {
		t.Error("users should have subscribers")
	}
}

func TestWildcardSubscription(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("consumer-1", "*")

	// Wildcard subscriber should appear for any stream
	consumers := sm.GetConsumersForStream("users")
	if len(consumers) != 1 {
		t.Errorf("wildcard subscriber should appear for 'users', got %d consumers", len(consumers))
	}

	consumers = sm.GetConsumersForStream("orders")
	if len(consumers) != 1 {
		t.Errorf("wildcard subscriber should appear for 'orders', got %d consumers", len(consumers))
	}

	if !sm.MatchesWildcard("consumer-1") {
		t.Error("consumer-1 should have wildcard subscription")
	}
}

func TestPatternSubscription(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("consumer-1", "user.*")

	consumers := sm.GetConsumersForStream("user.signup")
	if len(consumers) != 1 {
		t.Errorf("pattern 'user.*' should match 'user.signup', got %d consumers", len(consumers))
	}

	consumers = sm.GetConsumersForStream("order.created")
	if len(consumers) != 0 {
		t.Errorf("pattern 'user.*' should not match 'order.created', got %d consumers", len(consumers))
	}
}

func TestMultipleConsumers(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("consumer-1", "users")
	sm.Subscribe("consumer-2", "users")
	sm.Subscribe("consumer-3", "users")

	consumers := sm.GetConsumersForStream("users")
	if len(consumers) != 3 {
		t.Errorf("expected 3 consumers, got %d", len(consumers))
	}
}

func TestMultipleStreams(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("consumer-1", "users")
	sm.Subscribe("consumer-1", "orders")
	sm.Subscribe("consumer-1", "payments")

	streams := sm.GetStreamsForConsumer("consumer-1")
	if len(streams) != 3 {
		t.Errorf("expected 3 streams, got %d", len(streams))
	}
}

func TestConcurrentAccess(t *testing.T) {
	sm := NewSubscriptionManager()
	var wg sync.WaitGroup

	// Concurrent subscribes
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			consumerID := "consumer-" + string(rune('A'+id%26))
			sm.Subscribe(consumerID, "stream-1")
		}(i)
	}

	// Concurrent reads
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sm.GetConsumersForStream("stream-1")
		}()
	}

	wg.Wait()

	// Should not panic or deadlock
	if sm.GetSubscriptionCount() == 0 {
		t.Error("expected some subscriptions after concurrent access")
	}
}

func TestGetStats(t *testing.T) {
	sm := NewSubscriptionManager()

	sm.Subscribe("consumer-1", "users")
	sm.Subscribe("consumer-2", "orders")
	sm.Unsubscribe("consumer-1", "users")

	stats := sm.GetStats()
	if stats.SubscribeCount != 2 {
		t.Errorf("expected subscribe count 2, got %d", stats.SubscribeCount)
	}
	if stats.UnsubscribeCount != 1 {
		t.Errorf("expected unsubscribe count 1, got %d", stats.UnsubscribeCount)
	}
}
