package benchmark_test

import (
	"testing"

	"streaming-platform-go/internal/models"
)

// BenchmarkBufferedChannelSend measures buffered channel send (non-blocking).
func BenchmarkBufferedChannelSend(b *testing.B) {
	ch := make(chan *models.Event, b.N+1)
	event := &models.Event{Type: "bench", StreamID: "bench", Payload: map[string]interface{}{}}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		ch <- event
	}
}

// BenchmarkBufferedChannelReceive measures buffered channel receive.
func BenchmarkBufferedChannelReceive(b *testing.B) {
	ch := make(chan *models.Event, b.N+1)
	event := &models.Event{Type: "bench", StreamID: "bench", Payload: map[string]interface{}{}}
	for i := 0; i < b.N; i++ {
		ch <- event
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		<-ch
	}
}

// BenchmarkChannelThroughput measures send+receive round-trip on an unbuffered channel.
func BenchmarkChannelThroughput(b *testing.B) {
	ch := make(chan *models.Event)
	event := &models.Event{Type: "bench", StreamID: "bench", Payload: map[string]interface{}{}}

	go func() {
		for range ch {
		}
	}()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		ch <- event
	}
	close(ch)
}

// BenchmarkSelectSend measures non-blocking select send.
func BenchmarkSelectSend(b *testing.B) {
	ch := make(chan *models.Event, b.N+1)
	event := &models.Event{Type: "bench", StreamID: "bench", Payload: map[string]interface{}{}}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		select {
		case ch <- event:
		default:
		}
	}
}

// BenchmarkSelectMultiple measures select over multiple channels.
func BenchmarkSelectMultiple(b *testing.B) {
	ch1 := make(chan *models.Event, 1)
	ch2 := make(chan *models.Event, 1)
	done := make(chan struct{}, 1)
	event := &models.Event{Type: "bench", StreamID: "bench", Payload: map[string]interface{}{}}
	ch1 <- event

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		// Put something back so select always finds it
		if len(ch1) == 0 {
			ch1 <- event
		}
		select {
		case e := <-ch1:
			_ = e
		case e := <-ch2:
			_ = e
		case <-done:
		}
	}
}

// BenchmarkMakeChannel measures the cost of creating a buffered channel.
func BenchmarkMakeChannel(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		ch := make(chan *models.Event, 256)
		_ = ch
	}
}
