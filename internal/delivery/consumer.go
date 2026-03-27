// internal/delivery/consumer.go
package delivery

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"streaming-platform-go/internal/models"

	"github.com/gorilla/websocket"
	"github.com/rs/zerolog/log"
)

// ============================================================================
// Phase 5: Consumer (Single WebSocket Client)
// ============================================================================

// Consumer represents a single connected WebSocket client
type Consumer struct {
	ID              string
	conn            *websocket.Conn
	sendChan        chan []byte
	manager         *ConsumerManager
	subscriptions   *SubscriptionManager
	config          *ConsumerConfig
	createdAt       time.Time
	lastSeen        time.Time
	eventsDelivered atomic.Int64
	eventsFailed    atomic.Int64
	mu              sync.RWMutex
	ctx             context.Context
	cancel          context.CancelFunc
	done            chan struct{}
	closed          atomic.Bool
}

// ConsumerConfig holds consumer-level configuration
type ConsumerConfig struct {
	SendBufferSize int
	WriteTimeout   time.Duration
	ReadTimeout    time.Duration
	PingInterval   time.Duration
	PongTimeout    time.Duration
	MaxMessageSize int64
}

// ConsumerStats holds consumer statistics
type ConsumerStats struct {
	ID                 string        `json:"id"`
	ConnectedAt        time.Time     `json:"connected_at"`
	LastSeen           time.Time     `json:"last_seen"`
	EventsDelivered    int64         `json:"events_delivered"`
	EventsFailed       int64         `json:"events_failed"`
	Subscriptions      []string      `json:"subscriptions"`
	SendBufferUsage    float64       `json:"send_buffer_usage"`
	ConnectionDuration time.Duration `json:"connection_duration"`
}

// NewConsumer creates a new consumer from a WebSocket connection
func NewConsumer(id string, conn *websocket.Conn, manager *ConsumerManager, subs *SubscriptionManager, config *ConsumerConfig) *Consumer {
	ctx, cancel := context.WithCancel(context.Background())

	return &Consumer{
		ID:            id,
		conn:          conn,
		sendChan:      make(chan []byte, config.SendBufferSize),
		manager:       manager,
		subscriptions: subs,
		config:        config,
		createdAt:     time.Now(),
		lastSeen:      time.Now(),
		ctx:           ctx,
		cancel:        cancel,
		done:          make(chan struct{}),
	}
}

// Start begins the read and write pumps
func (c *Consumer) Start() {
	go c.writePump()
	go c.readPump()
}

// Stop gracefully disconnects the consumer
func (c *Consumer) Stop() {
	if c.closed.CompareAndSwap(false, true) {
		c.cancel()
		c.conn.Close()
		close(c.done)

		log.Info().
			Str("consumer_id", c.ID).
			Int64("events_delivered", c.eventsDelivered.Load()).
			Msg("Consumer stopped")
	}
}

// Send performs a non-blocking send to the consumer's send channel
func (c *Consumer) Send(data []byte) error {
	if c.closed.Load() {
		return models.ErrConsumerClosed
	}

	select {
	case c.sendChan <- data:
		return nil
	default:
		return models.ErrConsumerBufferFull
	}
}

// SendEvent serializes and sends an event to the consumer
func (c *Consumer) SendEvent(event *models.Event) error {
	msg := NewEventMessage(event)
	return c.SendMessage(msg)
}

// SendMessage serializes and sends a message to the consumer
func (c *Consumer) SendMessage(msg *Message) error {
	data, err := Serialize(msg)
	if err != nil {
		c.eventsFailed.Add(1)
		return err
	}

	if err := c.Send(data); err != nil {
		c.eventsFailed.Add(1)
		return err
	}

	c.eventsDelivered.Add(1)
	return nil
}

// IsConnected checks if the consumer is still connected
func (c *Consumer) IsConnected() bool {
	return !c.closed.Load()
}

// IsClosed checks if the consumer is closed
func (c *Consumer) IsClosed() bool {
	return c.closed.Load()
}

// IsStale checks if the consumer is stale based on timeout
func (c *Consumer) IsStale(timeout time.Duration) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return time.Since(c.lastSeen) > timeout
}

// UpdateLastSeen updates the last activity timestamp
func (c *Consumer) UpdateLastSeen() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastSeen = time.Now()
}

// GetStats returns consumer statistics
func (c *Consumer) GetStats() ConsumerStats {
	c.mu.RLock()
	lastSeen := c.lastSeen
	c.mu.RUnlock()

	subs := c.subscriptions.GetStreamsForConsumer(c.ID)

	var bufferUsage float64
	if c.config.SendBufferSize > 0 {
		bufferUsage = float64(len(c.sendChan)) / float64(c.config.SendBufferSize)
	}

	return ConsumerStats{
		ID:                 c.ID,
		ConnectedAt:        c.createdAt,
		LastSeen:           lastSeen,
		EventsDelivered:    c.eventsDelivered.Load(),
		EventsFailed:       c.eventsFailed.Load(),
		Subscriptions:      subs,
		SendBufferUsage:    bufferUsage,
		ConnectionDuration: time.Since(c.createdAt),
	}
}

// ============================================================================
// Read Pump (private) - reads messages from WebSocket
// ============================================================================

func (c *Consumer) readPump() {
	defer func() {
		c.manager.onConsumerDisconnect(c.ID)
		c.Stop()
	}()

	c.conn.SetReadLimit(c.config.MaxMessageSize)
	c.conn.SetReadDeadline(time.Now().Add(c.config.ReadTimeout))
	c.conn.SetPongHandler(func(string) error {
		c.UpdateLastSeen()
		c.conn.SetReadDeadline(time.Now().Add(c.config.ReadTimeout))
		return nil
	})

	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				log.Warn().
					Str("consumer_id", c.ID).
					Err(err).
					Msg("WebSocket read error")
			}
			return
		}

		c.UpdateLastSeen()
		c.handleMessage(message)
	}
}

// ============================================================================
// Write Pump (private) - writes messages to WebSocket
// ============================================================================

func (c *Consumer) writePump() {
	ticker := time.NewTicker(c.config.PingInterval)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case message, ok := <-c.sendChan:
			c.conn.SetWriteDeadline(time.Now().Add(c.config.WriteTimeout))
			if !ok {
				// Channel closed
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			if err := c.conn.WriteMessage(websocket.TextMessage, message); err != nil {
				log.Warn().
					Str("consumer_id", c.ID).
					Err(err).
					Msg("WebSocket write error")
				return
			}

		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(c.config.WriteTimeout))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}

		case <-c.ctx.Done():
			c.conn.WriteMessage(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			return
		}
	}
}

// ============================================================================
// Message Handling (private)
// ============================================================================

func (c *Consumer) handleMessage(data []byte) {
	msg, err := ParseClientMessage(data)
	if err != nil {
		errMsg := NewErrorMessage(ErrorCodeBadRequest, err.Error())
		c.SendMessage(errMsg)
		return
	}

	switch msg.Type {
	case MessageTypeSubscribe:
		if req, ok := msg.Payload.(SubscribeRequest); ok {
			c.handleSubscribe(&req)
		}
	case MessageTypeUnsubscribe:
		if req, ok := msg.Payload.(UnsubscribeRequest); ok {
			c.handleUnsubscribe(&req)
		}
	case MessageTypePing:
		c.handlePing()
	default:
		errMsg := NewErrorMessage(ErrorCodeBadRequest, "unknown message type: "+msg.Type)
		c.SendMessage(errMsg)
	}
}

func (c *Consumer) handleSubscribe(req *SubscribeRequest) {
	for _, streamID := range req.Streams {
		if err := c.subscriptions.Subscribe(c.ID, streamID); err != nil {
			errMsg := NewErrorMessage(ErrorCodeInternal, "failed to subscribe to "+streamID)
			c.SendMessage(errMsg)
			return
		}
	}

	confirmation := NewSubscribedMessage(req.Streams)
	c.SendMessage(confirmation)

	log.Info().
		Str("consumer_id", c.ID).
		Strs("streams", req.Streams).
		Msg("Consumer subscribed")
}

func (c *Consumer) handleUnsubscribe(req *UnsubscribeRequest) {
	for _, streamID := range req.Streams {
		c.subscriptions.Unsubscribe(c.ID, streamID)
	}

	confirmation := NewUnsubscribedMessage(req.Streams)
	c.SendMessage(confirmation)

	log.Info().
		Str("consumer_id", c.ID).
		Strs("streams", req.Streams).
		Msg("Consumer unsubscribed")
}

func (c *Consumer) handlePing() {
	pong := NewPongMessage()
	c.SendMessage(pong)
}
