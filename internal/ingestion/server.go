package ingestion

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/metrics"
	"streaming-platform-go/internal/models"

	"github.com/rs/zerolog/log"
)

// Server represents the ingestion HTTP server
type Server struct {
	config         *config.ServerConfig
	eventChan      chan *models.Event
	httpServer     *http.Server
	mux            *http.ServeMux
	metricsHandler http.Handler // Optional metrics middleware wrapper

	// Event counters
	eventsAccepted int64
	eventsRejected int64

	// Run state
	running atomic.Bool
}

// NewServer creates a new ingestion server
func NewServer(cfg *config.ServerConfig, eventChan chan *models.Event) *Server {
	s := &Server{
		config:    cfg,
		eventChan: eventChan,
	}

	// Create HTTP server with configured timeouts
	mux := http.NewServeMux()
	s.mux = mux

	// Register routes
	mux.HandleFunc("/events", s.handleEvent)
	mux.HandleFunc("/health", s.handleHealth)

	// Apply middleware chain: CORS -> Recovery -> Metrics (optional) -> Logging -> Handler
	var handler http.Handler = mux
	handler = s.loggingMiddleware(handler)
	// Note: metrics middleware will be injected via SetMetricsMiddleware before Start
	handler = s.recoveryMiddleware(handler)
	handler = s.corsMiddleware(handler)

	s.httpServer = &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Port),
		Handler:      handler,
		ReadTimeout:  time.Duration(cfg.ReadTimeout) * time.Second,
		WriteTimeout: time.Duration(cfg.WriteTimeout) * time.Second,
	}

	return s
}

// RegisterHandler registers an external HTTP handler on the server's mux
// Phase 5: Used to register the /ws WebSocket endpoint
func (s *Server) RegisterHandler(pattern string, handler http.Handler) {
	s.mux.Handle(pattern, handler)
	log.Info().
		Str("pattern", pattern).
		Msg("Registered external handler")
}

// SetMetricsMiddleware injects a metrics middleware wrapper into the server handler chain.
// Must be called before Start(). The wrapper will wrap the existing handler.
func (s *Server) SetMetricsMiddleware(wrapper func(http.Handler) http.Handler) {
	if wrapper == nil {
		return
	}
	// Re-build the handler chain with metrics middleware inserted
	var handler http.Handler = s.mux
	handler = s.loggingMiddleware(handler)
	handler = wrapper(handler)
	handler = s.recoveryMiddleware(handler)
	handler = s.corsMiddleware(handler)

	s.httpServer.Handler = handler
	log.Info().Msg("Metrics middleware injected into HTTP handler chain")
}

// SetAuthMiddleware injects an authentication middleware wrapper into the server handler chain.
// Must be called after SetMetricsMiddleware() if both are used.
// Final chain: CORS → Recovery → Auth → Logging → Mux
func (s *Server) SetAuthMiddleware(wrapper func(http.Handler) http.Handler) {
	if wrapper == nil {
		return
	}
	// Rebuild the complete chain from scratch to ensure proper ordering
	var handler http.Handler = s.mux
	handler = s.loggingMiddleware(handler)
	handler = wrapper(handler)               // Auth wraps mux+logging
	handler = s.recoveryMiddleware(handler)  // Recovery wraps auth
	handler = s.corsMiddleware(handler)      // CORS is outermost

	s.httpServer.Handler = handler
	log.Info().Msg("Auth middleware injected into HTTP handler chain")
}

// Name returns the server name for identification
func (s *Server) Name() string {
	return "HTTPServer"
}

// Start starts the HTTP server
func (s *Server) Start() error {
	log.Info().
		Int("port", s.config.Port).
		Msg("Starting HTTP server")

	s.running.Store(true)
	defer s.running.Store(false)

	if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("HTTP server error: %w", err)
	}
	return nil
}

// Shutdown gracefully shuts down the server
func (s *Server) Shutdown(ctx context.Context) error {
	log.Info().Msg("Shutting down HTTP server")
	return s.httpServer.Shutdown(ctx)
}

// IsRunning returns true if the HTTP server is currently listening
func (s *Server) IsRunning() bool {
	return s.running.Load()
}

// Handler struct for simpler use cases (legacy support)
type Handler struct {
	Input chan<- models.Event
}

// NewHandler creates a new Handler
func NewHandler(input chan<- models.Event) *Handler {
	return &Handler{Input: input}
}

// Ingest handles event ingestion requests (legacy handler)
func (h *Handler) Ingest(w http.ResponseWriter, r *http.Request) {
	var event models.Event

	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	// Push event into entry channel (Phase 2 responsibility)
	h.Input <- event

	// Log useful info from payload (safe extraction)
	user, _ := event.Payload["user"].(string)
	message, _ := event.Payload["message"].(string)

	log.Info().
		Str("stream", event.StreamID).
		Str("user", user).
		Str("message", message).
		Msg("Event ingested")

	w.WriteHeader(http.StatusAccepted)
}

// ============================================================================
// MetricSource Implementation
// ============================================================================

// CollectMetrics implements metrics.MetricSource
func (s *Server) CollectMetrics(registry *metrics.Registry) {
	accepted := atomic.LoadInt64(&s.eventsAccepted)
	rejected := atomic.LoadInt64(&s.eventsRejected)

	registry.RegisterGauge("ingestion_events_accepted", "Events accepted by ingestion", nil).
		Set(float64(accepted))
	registry.RegisterGauge("ingestion_events_rejected", "Events rejected by ingestion", nil).
		Set(float64(rejected))
	registry.RegisterGauge("ingestion_events_total", "Total events received by ingestion", nil).
		Set(float64(accepted + rejected))
}

// ComponentName implements metrics.MetricSource
func (s *Server) ComponentName() string {
	return "IngestionServer"
}
