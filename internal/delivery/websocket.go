// internal/delivery/websocket.go
package delivery

import (
	"net/http"
	"strings"
	"time"

	"streaming-platform-go/internal/broker"
	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/models"
	"streaming-platform-go/pkg/utils"

	"github.com/gorilla/websocket"
	"github.com/rs/zerolog/log"
)

// ============================================================================
// Phase 5: WebSocket Handler
// ============================================================================

// WebSocketHandler handles HTTP upgrade to WebSocket connections
type WebSocketHandler struct {
	manager  *ConsumerManager
	upgrader websocket.Upgrader
	config   *config.WebSocketConfig
	broker   *broker.Broker
}

// NewWebSocketHandler creates a new WebSocket handler
func NewWebSocketHandler(manager *ConsumerManager, b *broker.Broker, cfg *config.WebSocketConfig) *WebSocketHandler {
	h := &WebSocketHandler{
		manager: manager,
		config:  cfg,
		broker:  b,
	}

	h.upgrader = websocket.Upgrader{
		ReadBufferSize:    cfg.ReadBufferSize,
		WriteBufferSize:   cfg.WriteBufferSize,
		EnableCompression: cfg.EnableCompression,
		HandshakeTimeout:  time.Duration(cfg.HandshakeTimeout) * time.Second,
		CheckOrigin:       h.checkOrigin,
	}

	return h
}

// ServeHTTP implements the http.Handler interface
func (h *WebSocketHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.HandleUpgrade(w, r)
}

// HandleUpgrade upgrades an HTTP connection to WebSocket
func (h *WebSocketHandler) HandleUpgrade(w http.ResponseWriter, r *http.Request) {
	// 1. Validate HTTP method (GET only)
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// 2. Check max consumers limit
	if h.manager.Count() >= h.manager.config.MaxConsumers {
		http.Error(w, "Service unavailable: max consumers reached", http.StatusServiceUnavailable)
		return
	}

	// 3. Upgrade HTTP to WebSocket connection
	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Error().Err(err).Msg("WebSocket upgrade failed")
		return
	}

	// 4. Generate consumer ID
	consumerID := h.generateConsumerID()

	// 5. Parse initial subscriptions from query string
	initialStreams := h.parseInitialSubscriptions(r)

	// 6. Create consumer config from manager config
	consumerCfg := &ConsumerConfig{
		SendBufferSize: h.manager.config.SendBufferSize,
		WriteTimeout:   time.Duration(h.manager.config.WriteTimeout) * time.Second,
		ReadTimeout:    time.Duration(h.manager.config.ReadTimeout) * time.Second,
		PingInterval:   time.Duration(h.manager.config.PingInterval) * time.Second,
		PongTimeout:    time.Duration(h.manager.config.PongTimeout) * time.Second,
		MaxMessageSize: int64(h.manager.config.MaxMessageSize),
	}

	// 7. Create Consumer instance
	consumer := NewConsumer(consumerID, conn, h.manager, h.manager.GetSubscriptionManager(), consumerCfg)

	// 8. Register with ConsumerManager
	if err := h.manager.Register(consumer); err != nil {
		log.Error().Err(err).Str("consumer_id", consumerID).Msg("Failed to register consumer")
		conn.WriteMessage(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseInternalServerErr, err.Error()))
		conn.Close()
		return
	}

	// 9. Apply initial subscriptions
	subs := h.manager.GetSubscriptionManager()
	for _, streamID := range initialStreams {
		if err := subs.Subscribe(consumerID, streamID); err != nil {
			log.Error().Err(err).
				Str("consumer_id", consumerID).
				Str("stream_id", streamID).
				Msg("Failed to subscribe")
		}
	}

	// 10. Send welcome message
	welcomeMsg := NewConnectedMessage(consumerID, initialStreams)
	consumer.SendMessage(welcomeMsg)

	// 11. Send subscribed confirmation if there are initial subscriptions
	if len(initialStreams) > 0 {
		subMsg := NewSubscribedMessage(initialStreams)
		consumer.SendMessage(subMsg)
	}

	// 12. Start consumer read/write pumps
	consumer.Start()

	log.Info().
		Str("consumer_id", consumerID).
		Strs("initial_streams", initialStreams).
		Str("remote_addr", r.RemoteAddr).
		Msg("New WebSocket connection")
}

// checkOrigin validates the origin header
func (h *WebSocketHandler) checkOrigin(r *http.Request) bool {
	if h.config.AllowAllOrigins {
		return true
	}

	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}

	for _, allowed := range h.config.AllowedOrigins {
		if allowed == "*" || allowed == origin {
			return true
		}
	}

	return false
}

// parseInitialSubscriptions extracts stream subscriptions from query parameters
func (h *WebSocketHandler) parseInitialSubscriptions(r *http.Request) []string {
	streamsParam := r.URL.Query().Get("streams")
	if streamsParam == "" {
		return nil
	}

	streams := strings.Split(streamsParam, ",")
	result := make([]string, 0, len(streams))
	for _, s := range streams {
		s = strings.TrimSpace(s)
		if s != "" {
			result = append(result, s)
		}
	}

	// Validate streams exist (except wildcard)
	validated := make([]string, 0, len(result))
	for _, s := range result {
		if s == "*" {
			validated = append(validated, s)
			continue
		}
		// Allow subscription even if stream doesn't exist yet (dynamic streams)
		validated = append(validated, s)
	}

	return validated
}

// generateConsumerID creates a unique consumer ID
func (h *WebSocketHandler) generateConsumerID() string {
	return utils.GenerateConsumerID()
}

// CheckMaxConsumers checks if the maximum consumer limit has been reached
// Exported for use by error handling in other packages
func (h *WebSocketHandler) CheckMaxConsumers() error {
	if h.manager.Count() >= h.manager.config.MaxConsumers {
		return models.ErrMaxConsumersReached
	}
	return nil
}
