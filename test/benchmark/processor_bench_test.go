package benchmark_test

import (
	"context"
	"testing"
	"time"

	"streaming-platform-go/internal/processor"
	"streaming-platform-go/internal/models"
)

func benchPipeline(b *testing.B) *processor.Pipeline {
	b.Helper()
	filter, err := processor.NewFilterProcessor("bench-filter", processor.FilterModeInclude, nil)
	if err != nil {
		b.Fatalf("create filter: %v", err)
	}
	enricher := processor.NewEnricherProcessor("bench-enrich", []processor.EnrichRule{
		{Type: processor.EnrichAddTimestamp, Field: "processed_at"},
	})
	return processor.NewPipeline(filter, enricher)
}

func benchEventForProcessor() *models.Event {
	return &models.Event{
		ID:        "bench-id",
		Type:      "bench.event",
		StreamID:  "bench",
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"key": "value", "num": 42},
	}
}

// BenchmarkFilterProcessor measures filter evaluation in isolation.
func BenchmarkFilterProcessor(b *testing.B) {
	filter, err := processor.NewFilterProcessor("bench", processor.FilterModeInclude, nil)
	if err != nil {
		b.Fatalf("create filter: %v", err)
	}
	event := benchEventForProcessor()
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, _ = filter.Process(ctx, event)
	}
}

// BenchmarkEnricherProcessor measures enrichment in isolation.
func BenchmarkEnricherProcessor(b *testing.B) {
	enricher := processor.NewEnricherProcessor("bench", []processor.EnrichRule{
		{Type: processor.EnrichAddTimestamp, Field: "ts"},
	})
	event := benchEventForProcessor()
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, _ = enricher.Process(ctx, event)
	}
}

// BenchmarkPipeline measures a full filter+enrich pipeline pass.
func BenchmarkPipeline(b *testing.B) {
	pipeline := benchPipeline(b)
	event := benchEventForProcessor()
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, _ = pipeline.Process(ctx, event)
	}
}

// BenchmarkPipeline_Parallel measures pipeline under parallel concurrency.
func BenchmarkPipeline_Parallel(b *testing.B) {
	pipeline := benchPipeline(b)
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		event := benchEventForProcessor()
		for pb.Next() {
			_, _ = pipeline.Process(ctx, event)
		}
	})
}

// BenchmarkEventClone_Processor measures cloning events before processing.
func BenchmarkEventClone_Processor(b *testing.B) {
	event := benchEventForProcessor()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		cloned := event.Clone()
		_ = cloned
	}
}
