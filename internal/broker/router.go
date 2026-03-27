// internal/broker/router.go
package broker

import (
	"context"
	"sync/atomic"

	"github.com/rs/zerolog/log"
	"streaming-platform-go/internal/models"
)

// Router routes events from input channel to appropriate streams
type Router struct {
	streamManager   *StreamManager
	inputChan       <-chan *models.Event
	defaultStreamID string
	autoCreate      bool

	// Metrics
	routedCount  atomic.Int64
	droppedCount atomic.Int64

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

// NewRouter creates a new event router
func NewRouter(sm *StreamManager, inputChan <-chan *models.Event, defaultStreamID string, autoCreate bool) *Router {
	ctx, cancel := context.WithCancel(context.Background())

	return &Router{
		streamManager:   sm,
		inputChan:       inputChan,
		defaultStreamID: defaultStreamID,
		autoCreate:      autoCreate,
		ctx:             ctx,
		cancel:          cancel,
		done:            make(chan struct{}),
	}
}

// Start begins routing events (blocking - run in goroutine)
func (r *Router) Start() {
	log.Info().Msg("Event router started")
	defer close(r.done)

	for {
		select {
		case <-r.ctx.Done():
			log.Info().Msg("Event router stopped - context cancelled")
			return

		case event, ok := <-r.inputChan:
			if !ok {
				log.Info().Msg("Event router stopped - input channel closed")
				return
			}
			r.routeEvent(event)
		}
	}
}

// routeEvent routes a single event to its target stream
func (r *Router) routeEvent(event *models.Event) {
	if event == nil {
		log.Warn().Msg("Received nil event, skipping")
		return
	}

	// Determine target stream
	streamID := event.StreamID
	if streamID == "" {
		streamID = r.defaultStreamID
		if streamID == "" {
			log.Warn().
				Str("event_id", event.ID).
				Str("event_type", event.Type).
				Msg("Event has no stream_id and no default configured, dropping")
			r.droppedCount.Add(1)
			return
		}
	}

	// Get or create stream
	var stream *models.Stream
	var err error

	if r.autoCreate {
		stream, err = r.streamManager.GetOrCreateStream(streamID)
	} else {
		stream, err = r.streamManager.GetStream(streamID)
	}

	if err != nil {
		log.Error().
			Err(err).
			Str("event_id", event.ID).
			Str("stream_id", streamID).
			Msg("Failed to get stream, dropping event")
		r.droppedCount.Add(1)
		return
	}

	// Non-blocking send to stream channel
	select {
	case stream.Channel <- event:
		stream.IncrementCount()
		r.routedCount.Add(1)

		log.Debug().
			Str("event_id", event.ID).
			Str("event_type", event.Type).
			Str("stream_id", streamID).
			Int("buffer_length", stream.BufferLength()).
			Msg("Event routed to stream")

	default:
		r.droppedCount.Add(1)
		log.Warn().
			Str("event_id", event.ID).
			Str("stream_id", streamID).
			Float64("buffer_utilization", stream.BufferUtilization()).
			Msg("Stream buffer full, event dropped")
	}
}

// Stop stops the router
func (r *Router) Stop() {
	r.cancel()
	<-r.done
}

// GetRoutedCount returns the number of successfully routed events
func (r *Router) GetRoutedCount() int64 {
	return r.routedCount.Load()
}

// GetDroppedCount returns the number of dropped events
func (r *Router) GetDroppedCount() int64 {
	return r.droppedCount.Load()
}