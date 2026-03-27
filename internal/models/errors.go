// internal/models/errors.go
package models

import "errors"

// ============================================================================
// ERRORS (Phase 1-2)
// ============================================================================

var (
	// Event errors
	ErrMissingEventType = errors.New("event type is required")
	ErrMissingStreamID  = errors.New("stream_id is required")
	ErrEmptyPayload     = errors.New("payload cannot be empty")

	// Stream errors
	ErrStreamNotFound      = errors.New("stream not found")
	ErrStreamAlreadyExists = errors.New("stream already exists")
	ErrStreamTimeout       = errors.New("stream operation timed out")
	ErrStreamBufferFull    = errors.New("stream buffer is full")

	// Consumer errors
	ErrConsumerNotFound      = errors.New("consumer not found")
	ErrConsumerAlreadyExists = errors.New("consumer already exists")
	ErrConsumerDisconnected  = errors.New("consumer disconnected")

	// System errors
	ErrSystemOverloaded = errors.New("system is overloaded")
	ErrShuttingDown     = errors.New("system is shutting down")
)

// ============================================================================
// NEW ERRORS (Phase 3) - ADDED
// ============================================================================

var (
	// Additional event errors
	ErrNilEvent = errors.New("event cannot be nil")

	// Additional stream errors
	ErrMaxStreamsReached = errors.New("maximum number of streams reached")

	// Broker errors
	ErrBrokerAlreadyRunning = errors.New("broker is already running")
	ErrBrokerNotRunning     = errors.New("broker is not running")
)

// ============================================================================
// NEW ERRORS (Phase 5) - Consumer Delivery
// ============================================================================

var (
	// Consumer delivery errors
	ErrConsumerBufferFull  = errors.New("consumer send buffer is full")
	ErrConsumerClosed      = errors.New("consumer connection is closed")
	ErrMaxConsumersReached = errors.New("maximum consumers limit reached")

	// WebSocket message errors
	ErrInvalidMessage     = errors.New("invalid WebSocket message format")
	ErrInvalidMessageType = errors.New("unknown message type")
	ErrSubscriptionFailed = errors.New("failed to subscribe")
	ErrStreamNotAvailable = errors.New("stream does not exist")

	// Delivery errors
	ErrDeliveryFailed  = errors.New("event delivery failed")
	ErrDeliveryTimeout = errors.New("delivery timed out")

	// Broadcaster errors
	ErrBroadcasterNotRunning     = errors.New("broadcaster not running")
	ErrBroadcasterAlreadyRunning = errors.New("broadcaster already started")
)

// ============================================================================
// NEW ERRORS (Phase 6) - Metrics & Observability
// ============================================================================

var (
	// Metric errors
	ErrMetricNotFound      = errors.New("metric not found")
	ErrMetricAlreadyExists = errors.New("metric already exists")
	ErrInvalidMetricType   = errors.New("invalid metric type")

	// Collector errors
	ErrCollectorNotRunning     = errors.New("collector is not running")
	ErrCollectorAlreadyRunning = errors.New("collector is already running")

	// Health check errors
	ErrHealthCheckFailed  = errors.New("health check failed")
	ErrHealthCheckTimeout = errors.New("health check timed out")
)

// ============================================================================
// NEW ERRORS (Phase 7) - Backpressure & Stability
// ============================================================================

var (
	// Circuit breaker errors
	ErrCircuitOpen     = errors.New("circuit breaker is open")
	ErrCircuitHalfOpen = errors.New("circuit breaker is half-open, limited requests")

	// Rate limiter errors
	ErrRateLimited = errors.New("request rate exceeded")

	// Load shedding errors
	ErrLoadShed = errors.New("event shed due to overload")

	// Backpressure errors
	ErrBackpressureBlock   = errors.New("blocked waiting for buffer space")
	ErrBackpressureTimeout = errors.New("block timeout exceeded")
)

// ============================================================================
// NEW ERRORS (Phase 8) - Sliding Window Analytics
// ============================================================================

var (
	// Analytics rule errors
	ErrRuleNotFound      = errors.New("analytics rule not found")
	ErrRuleAlreadyExists = errors.New("analytics rule already exists")
	ErrWindowNotFound    = errors.New("analytics window not found")
	ErrMaxRulesReached   = errors.New("maximum analytics rules reached")
	ErrMaxGroupsReached  = errors.New("maximum groups per rule reached")

	// Analytics query errors
	ErrInvalidQuery       = errors.New("invalid analytics query")
	ErrInvalidAggregation = errors.New("unknown aggregation type")
	ErrInvalidWindowType  = errors.New("unknown window type")
	ErrFieldNotNumeric    = errors.New("field value is not numeric")
	ErrAnalyticsDisabled  = errors.New("analytics engine is not enabled")
)
