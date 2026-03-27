package analytics

import (
	"streaming-platform-go/internal/models"
	"testing"
	"time"
)

func TestNewGrouper(t *testing.T) {
	dims := []Dimension{
		{Name: "event_type", Field: "type"},
	}
	g := NewGrouper(dims)
	if len(g.GetDimensions()) != 1 {
		t.Errorf("expected 1 dimension, got %d", len(g.GetDimensions()))
	}
}

func TestGrouper_GetGroupKey(t *testing.T) {
	g := NewGrouper([]Dimension{
		{Name: "event_type", Field: "type"},
		{Name: "stream", Field: "stream_id"},
	})

	event := &models.Event{
		ID:        "1",
		Type:      "user.signup",
		StreamID:  "users",
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{},
		Metadata:  models.EventMetadata{},
	}

	key := g.GetGroupKey(event)

	if key.Values["event_type"] != "user.signup" {
		t.Errorf("expected event_type 'user.signup', got '%s'", key.Values["event_type"])
	}
	if key.Values["stream"] != "users" {
		t.Errorf("expected stream 'users', got '%s'", key.Values["stream"])
	}
	if key.Hash != "event_type=user.signup|stream=users" {
		t.Errorf("unexpected hash: %s", key.Hash)
	}
}

func TestGrouper_SingleDimension(t *testing.T) {
	g := NewGrouper([]Dimension{
		{Name: "event_type", Field: "type"},
	})

	event := &models.Event{
		Type:     "order.created",
		StreamID: "orders",
		Payload:  map[string]interface{}{},
	}

	key := g.GetGroupKey(event)
	if key.Hash != "event_type=order.created" {
		t.Errorf("unexpected hash: %s", key.Hash)
	}
}

func TestGrouper_MultipleDimensions(t *testing.T) {
	g := NewGrouper([]Dimension{
		{Name: "stream_id", Field: "stream_id"},
		{Name: "method", Field: "payload.method"},
	})

	event := &models.Event{
		Type:     "payment",
		StreamID: "payments",
		Payload:  map[string]interface{}{"method": "credit_card"},
	}

	key := g.GetGroupKey(event)
	if key.Values["stream_id"] != "payments" {
		t.Errorf("expected stream_id 'payments', got '%s'", key.Values["stream_id"])
	}
	if key.Values["method"] != "credit_card" {
		t.Errorf("expected method 'credit_card', got '%s'", key.Values["method"])
	}
	// Keys should be sorted: method comes before stream_id
	if key.Hash != "method=credit_card|stream_id=payments" {
		t.Errorf("unexpected hash: %s", key.Hash)
	}
}

func TestGrouper_MissingField(t *testing.T) {
	g := NewGrouper([]Dimension{
		{Name: "user", Field: "payload.user_id"},
	})

	event := &models.Event{
		Type:    "test",
		Payload: map[string]interface{}{},
	}

	key := g.GetGroupKey(event)
	if key.Values["user"] != "" {
		t.Errorf("expected empty value for missing field, got '%s'", key.Values["user"])
	}
}

func TestGrouper_NestedField(t *testing.T) {
	g := NewGrouper([]Dimension{
		{Name: "city", Field: "payload.address.city"},
	})

	event := &models.Event{
		Type: "test",
		Payload: map[string]interface{}{
			"address": map[string]interface{}{
				"city": "NYC",
			},
		},
	}

	key := g.GetGroupKey(event)
	if key.Values["city"] != "NYC" {
		t.Errorf("expected 'NYC', got '%s'", key.Values["city"])
	}
}

func TestGrouper_AddDimension(t *testing.T) {
	g := NewGrouper([]Dimension{})
	g.AddDimension(Dimension{Name: "type", Field: "type"})
	if len(g.GetDimensions()) != 1 {
		t.Errorf("expected 1 dimension after add")
	}
}

func TestGrouper_RemoveDimension(t *testing.T) {
	g := NewGrouper([]Dimension{
		{Name: "a", Field: "type"},
		{Name: "b", Field: "stream_id"},
	})

	if err := g.RemoveDimension("a"); err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if len(g.GetDimensions()) != 1 {
		t.Errorf("expected 1 dimension after remove")
	}

	if err := g.RemoveDimension("nonexistent"); err == nil {
		t.Error("expected error for nonexistent dimension")
	}
}

func TestGrouper_HashConsistency(t *testing.T) {
	g := NewGrouper([]Dimension{
		{Name: "event_type", Field: "type"},
		{Name: "stream", Field: "stream_id"},
	})

	event := &models.Event{
		Type:     "test",
		StreamID: "s1",
		Payload:  map[string]interface{}{},
	}

	key1 := g.GetGroupKey(event)
	key2 := g.GetGroupKey(event)

	if key1.Hash != key2.Hash {
		t.Errorf("hashes should be consistent: %s vs %s", key1.Hash, key2.Hash)
	}
}
