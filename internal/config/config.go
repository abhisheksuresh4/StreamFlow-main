package config

import (
	"fmt"
	"os"

	"github.com/rs/zerolog/log"
	"gopkg.in/yaml.v3"
)

// Config holds all application configuration
type Config struct {
	Server       ServerConfig       `yaml:"server"`
	Broker       BrokerConfig       `yaml:"broker"`
	Workers      WorkerConfig       `yaml:"workers"`
	Metrics      MetricsConfig      `yaml:"metrics"`
	Backpressure BackpressureConfig `yaml:"backpressure"`
	Logging      LoggingConfig      `yaml:"logging"`
	Shutdown     ShutdownConfig     `yaml:"shutdown"`
	Delivery     DeliveryConfig     `yaml:"delivery"`
	Analytics    AnalyticsConfig    `yaml:"analytics"`
}

// ServerConfig holds HTTP server configuration
type ServerConfig struct {
	Port           int   `yaml:"port"`
	ReadTimeout    int   `yaml:"read_timeout"`
	WriteTimeout   int   `yaml:"write_timeout"`
	MaxRequestSize int64 `yaml:"max_request_size"`
}

// BrokerConfig holds stream broker configuration
type BrokerConfig struct {
	BufferSize      int    `yaml:"buffer_size"`
	MaxStreams      int    `yaml:"max_streams"`
	DefaultStreamID string `yaml:"default_stream_id"`
	AutoCreate      bool   `yaml:"auto_create"`
}

// WorkerConfig holds worker pool configuration
type WorkerConfig struct {
	PoolSize  int `yaml:"pool_size"`
	QueueSize int `yaml:"queue_size"`
}

// MetricsConfig holds metrics configuration
type MetricsConfig struct {
	Enabled   bool                `yaml:"enabled"`
	Port      int                 `yaml:"port"`
	Path      string              `yaml:"path"`
	Collector MetricsCollectorCfg `yaml:"collector"`
	Exporter  MetricsExporterCfg  `yaml:"exporter"`
	Reporter  MetricsReporterCfg  `yaml:"reporter"`
	Health    MetricsHealthCfg    `yaml:"health"`
}

// MetricsCollectorCfg holds collector sub-configuration
type MetricsCollectorCfg struct {
	Enabled             bool   `yaml:"enabled"`
	CollectIntervalMs   int    `yaml:"collect_interval_ms"`
	Prefix              string `yaml:"prefix"`
	HistorySize         int    `yaml:"history_size"`
	EnableSystemMetrics bool   `yaml:"enable_system_metrics"`
}

// MetricsExporterCfg holds exporter sub-configuration
type MetricsExporterCfg struct {
	Enabled     bool   `yaml:"enabled"`
	Path        string `yaml:"path"`
	StatsPath   string `yaml:"stats_path"`
	HealthPath  string `yaml:"health_path"`
	EnablePprof bool   `yaml:"enable_pprof"`
}

// MetricsReporterCfg holds reporter sub-configuration
type MetricsReporterCfg struct {
	Enabled          bool `yaml:"enabled"`
	IntervalSeconds  int  `yaml:"interval_seconds"`
	IncludeStreams   bool `yaml:"include_streams"`
	IncludeConsumers bool `yaml:"include_consumers"`
	IncludeSystem    bool `yaml:"include_system"`
}

// MetricsHealthCfg holds health check sub-configuration
type MetricsHealthCfg struct {
	Enabled            bool    `yaml:"enabled"`
	CheckTimeoutMs     int     `yaml:"check_timeout_ms"`
	MemoryThresholdMB  float64 `yaml:"memory_threshold_mb"`
	GoroutineThreshold int     `yaml:"goroutine_threshold"`
}

// BackpressureConfig holds backpressure configuration
type BackpressureConfig struct {
	Enabled           bool                      `yaml:"enabled"`
	Strategy          string                    `yaml:"strategy"`
	MaxBufferPercent  float64                   `yaml:"max_buffer_percent"`
	CheckIntervalMs   int                       `yaml:"check_interval_ms"`
	BlockTimeoutMs    int                       `yaml:"block_timeout_ms"`
	Thresholds        BackpressureThresholdsCfg `yaml:"thresholds"`
	CircuitBreaker    CircuitBreakerCfg         `yaml:"circuit_breaker"`
	RateLimiter       RateLimiterCfg            `yaml:"rate_limiter"`
	ClientRateLimiter ClientRateLimiterCfg      `yaml:"client_rate_limiter"`
	LoadShedder       LoadShedderCfg            `yaml:"load_shedder"`
}

// BackpressureThresholdsCfg holds pressure threshold configuration
type BackpressureThresholdsCfg struct {
	Low      float64 `yaml:"low"`
	Medium   float64 `yaml:"medium"`
	High     float64 `yaml:"high"`
	Critical float64 `yaml:"critical"`
}

// CircuitBreakerCfg holds circuit breaker configuration
type CircuitBreakerCfg struct {
	FailureThreshold    int `yaml:"failure_threshold"`
	SuccessThreshold    int `yaml:"success_threshold"`
	TimeoutSeconds      int `yaml:"timeout_seconds"`
	HalfOpenMaxRequests int `yaml:"half_open_max_requests"`
}

// RateLimiterCfg holds rate limiter configuration
type RateLimiterCfg struct {
	Enabled bool    `yaml:"enabled"`
	Rate    float64 `yaml:"rate"`
	Burst   int     `yaml:"burst"`
}

// ClientRateLimiterCfg holds per-client rate limiter configuration
type ClientRateLimiterCfg struct {
	Enabled                bool    `yaml:"enabled"`
	Rate                   float64 `yaml:"rate"`
	Burst                  int     `yaml:"burst"`
	MaxClients             int     `yaml:"max_clients"`
	CleanupIntervalSeconds int     `yaml:"cleanup_interval_seconds"`
}

// LoadShedderCfg holds load shedder configuration
type LoadShedderCfg struct {
	Enabled         bool              `yaml:"enabled"`
	DefaultPriority string            `yaml:"default_priority"`
	Rules           []LoadShedderRule `yaml:"rules"`
	Policy          LoadShedderPolicy `yaml:"policy"`
}

// LoadShedderRule holds a single load shedder rule
type LoadShedderRule struct {
	Name     string `yaml:"name"`
	Field    string `yaml:"field"`
	Pattern  string `yaml:"pattern"`
	Priority string `yaml:"priority"`
}

// LoadShedderPolicy holds the shedding policy thresholds
type LoadShedderPolicy struct {
	BestEffortThreshold string `yaml:"best_effort_threshold"`
	LowThreshold        string `yaml:"low_threshold"`
	MediumThreshold     string `yaml:"medium_threshold"`
	HighThreshold       string `yaml:"high_threshold"`
}

// LoggingConfig holds logging configuration
type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// ShutdownConfig holds graceful shutdown configuration
type ShutdownConfig struct {
	TimeoutSeconds          int                   `yaml:"timeout_seconds"`
	ComponentTimeoutSeconds int                   `yaml:"component_timeout_seconds"`
	DrainTimeoutSeconds     int                   `yaml:"drain_timeout_seconds"`
	ForceExitTimeoutSeconds int                   `yaml:"force_exit_timeout_seconds"`
	LogProgress             bool                  `yaml:"log_progress"`
	Drain                   ShutdownDrainCfg      `yaml:"drain"`
	Components              ShutdownComponentsCfg `yaml:"components"`
}

// ShutdownDrainCfg controls channel drain behaviour during shutdown.
type ShutdownDrainCfg struct {
	PollIntervalMs int  `yaml:"poll_interval_ms"`
	LogProgress    bool `yaml:"log_progress"`
}

// ShutdownComponentsCfg holds per-component override timeouts and criticality.
type ShutdownComponentsCfg struct {
	HTTPServer   ShutdownComponentCfg `yaml:"http_server"`
	Broker       ShutdownComponentCfg `yaml:"broker"`
	Processor    ShutdownComponentCfg `yaml:"processor"`
	Delivery     ShutdownComponentCfg `yaml:"delivery"`
	Metrics      ShutdownComponentCfg `yaml:"metrics"`
	Backpressure ShutdownComponentCfg `yaml:"backpressure"`
	Analytics    ShutdownComponentCfg `yaml:"analytics"`
}

// ShutdownComponentCfg holds per-component shutdown settings.
type ShutdownComponentCfg struct {
	TimeoutSeconds int  `yaml:"timeout_seconds"`
	Critical       bool `yaml:"critical"`
}

// ============================================================================
// Phase 5: Delivery Configuration
// ============================================================================

// DeliveryConfig holds all consumer delivery configuration
type DeliveryConfig struct {
	WebSocket   WebSocketConfig       `yaml:"websocket"`
	Consumer    ConsumerManagerConfig `yaml:"consumer"`
	Broadcaster BroadcasterConfig     `yaml:"broadcaster"`
}

// WebSocketConfig holds WebSocket upgrade configuration
type WebSocketConfig struct {
	ReadBufferSize    int      `yaml:"read_buffer_size"`
	WriteBufferSize   int      `yaml:"write_buffer_size"`
	AllowedOrigins    []string `yaml:"allowed_origins"`
	AllowAllOrigins   bool     `yaml:"allow_all_origins"`
	EnableCompression bool     `yaml:"enable_compression"`
	HandshakeTimeout  int      `yaml:"handshake_timeout"`
}

// ConsumerManagerConfig holds consumer manager configuration
type ConsumerManagerConfig struct {
	MaxConsumers    int `yaml:"max_consumers"`
	StaleTimeout    int `yaml:"stale_timeout"`
	CleanupInterval int `yaml:"cleanup_interval"`
	SendBufferSize  int `yaml:"send_buffer_size"`
	WriteTimeout    int `yaml:"write_timeout"`
	ReadTimeout     int `yaml:"read_timeout"`
	PingInterval    int `yaml:"ping_interval"`
	PongTimeout     int `yaml:"pong_timeout"`
	MaxMessageSize  int `yaml:"max_message_size"`
}

// BroadcasterConfig holds broadcaster configuration
type BroadcasterConfig struct {
	DeliveryTimeout int  `yaml:"delivery_timeout"`
	MaxRetries      int  `yaml:"max_retries"`
	RetryDelay      int  `yaml:"retry_delay"`
	DropOnFull      bool `yaml:"drop_on_full"`
	StatsInterval   int  `yaml:"stats_interval"`
}

// ============================================================================
// Phase 8: Analytics Configuration
// ============================================================================

// AnalyticsConfig holds analytics engine configuration
type AnalyticsConfig struct {
	Enabled bool               `yaml:"enabled"`
	Store   AnalyticsStoreCfg  `yaml:"store"`
	Rules   []AnalyticsRuleCfg `yaml:"rules"`
}

// AnalyticsStoreCfg holds analytics store settings
type AnalyticsStoreCfg struct {
	MaxRules                  int `yaml:"max_rules"`
	MaxGroupsPerRule          int `yaml:"max_groups_per_rule"`
	MaxValuesPerBucket        int `yaml:"max_values_per_bucket"`
	ExpirationIntervalSeconds int `yaml:"expiration_interval_seconds"`
}

// AnalyticsRuleCfg holds an analytics rule from config
type AnalyticsRuleCfg struct {
	Name        string                   `yaml:"name"`
	Description string                   `yaml:"description"`
	Filter      AnalyticsFilterCfg       `yaml:"filter"`
	Windows     []AnalyticsWindowCfg     `yaml:"windows"`
	Aggregators []AnalyticsAggregatorCfg `yaml:"aggregators"`
	GroupBy     []AnalyticsDimensionCfg  `yaml:"group_by"`
}

// AnalyticsFilterCfg holds rule filter settings
type AnalyticsFilterCfg struct {
	EventTypes []string `yaml:"event_types"`
	StreamIDs  []string `yaml:"stream_ids"`
	TypePrefix string   `yaml:"type_prefix"`
}

// AnalyticsWindowCfg holds window settings from config
type AnalyticsWindowCfg struct {
	Name               string `yaml:"name"`
	Type               string `yaml:"type"`
	Duration           string `yaml:"duration"`
	BucketSize         string `yaml:"bucket_size"`
	SessionIdleTimeout string `yaml:"session_idle_timeout"`
}

// AnalyticsAggregatorCfg holds aggregator settings from config
type AnalyticsAggregatorCfg struct {
	Name       string  `yaml:"name"`
	Type       string  `yaml:"type"`
	Field      string  `yaml:"field"`
	Percentile float64 `yaml:"percentile"`
}

// AnalyticsDimensionCfg holds dimension settings from config
type AnalyticsDimensionCfg struct {
	Name  string `yaml:"name"`
	Field string `yaml:"field"`
}

// Load reads configuration from file
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	// Set defaults
	cfg.setDefaults()

	// Validate
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return &cfg, nil
}

// setDefaults sets default values for optional fields
func (c *Config) setDefaults() {
	// LAB 1: Variables, Values, and Types
	log.Debug().
		Str("lab", "LAB-1: Variables & Types").
		Int("server_port", c.Server.Port).                          // int type
		Int64("max_request_size", c.Server.MaxRequestSize).         // int64 type
		Bool("auto_create", c.Broker.AutoCreate).                   // bool type
		Str("log_level", c.Logging.Level).                          // string type
		Float64("max_buffer_pct", c.Backpressure.MaxBufferPercent). // float64 type
		Msg("Demonstrating primitive types: int, int64, bool, string, float64")
	if c.Server.Port == 0 {
		c.Server.Port = 8080
	}
	if c.Server.ReadTimeout == 0 {
		c.Server.ReadTimeout = 10
	}
	if c.Server.WriteTimeout == 0 {
		c.Server.WriteTimeout = 10
	}
	if c.Server.MaxRequestSize == 0 {
		c.Server.MaxRequestSize = 1048576 // 1MB
	}

	if c.Broker.BufferSize == 0 {
		c.Broker.BufferSize = 1000
	}
	if c.Broker.MaxStreams == 0 {
		c.Broker.MaxStreams = 100
	}
	if c.Broker.DefaultStreamID == "" {
		c.Broker.DefaultStreamID = "default"
	}

	if c.Workers.PoolSize == 0 {
		c.Workers.PoolSize = 10
	}
	if c.Workers.QueueSize == 0 {
		c.Workers.QueueSize = 500
	}

	if c.Metrics.Port == 0 {
		c.Metrics.Port = 9090
	}
	if c.Metrics.Path == "" {
		c.Metrics.Path = "/metrics"
	}

	// Phase 6: Metrics sub-config defaults
	if c.Metrics.Collector.CollectIntervalMs == 0 {
		c.Metrics.Collector.CollectIntervalMs = 5000
	}
	if c.Metrics.Collector.Prefix == "" {
		c.Metrics.Collector.Prefix = "sp"
	}
	if c.Metrics.Collector.HistorySize == 0 {
		c.Metrics.Collector.HistorySize = 60
	}

	if c.Metrics.Exporter.Path == "" {
		c.Metrics.Exporter.Path = "/metrics"
	}
	if c.Metrics.Exporter.StatsPath == "" {
		c.Metrics.Exporter.StatsPath = "/stats"
	}
	if c.Metrics.Exporter.HealthPath == "" {
		c.Metrics.Exporter.HealthPath = "/health"
	}

	if c.Metrics.Reporter.IntervalSeconds == 0 {
		c.Metrics.Reporter.IntervalSeconds = 30
	}

	if c.Metrics.Health.CheckTimeoutMs == 0 {
		c.Metrics.Health.CheckTimeoutMs = 5000
	}
	if c.Metrics.Health.MemoryThresholdMB == 0 {
		c.Metrics.Health.MemoryThresholdMB = 512
	}
	if c.Metrics.Health.GoroutineThreshold == 0 {
		c.Metrics.Health.GoroutineThreshold = 10000
	}

	if c.Backpressure.Strategy == "" {
		c.Backpressure.Strategy = "adaptive"
	}
	if c.Backpressure.MaxBufferPercent == 0 {
		c.Backpressure.MaxBufferPercent = 0.80
	}
	if c.Backpressure.CheckIntervalMs == 0 {
		c.Backpressure.CheckIntervalMs = 1000
	}
	if c.Backpressure.BlockTimeoutMs == 0 {
		c.Backpressure.BlockTimeoutMs = 5000
	}
	if c.Backpressure.Thresholds.Low == 0 {
		c.Backpressure.Thresholds.Low = 0.50
	}
	if c.Backpressure.Thresholds.Medium == 0 {
		c.Backpressure.Thresholds.Medium = 0.70
	}
	if c.Backpressure.Thresholds.High == 0 {
		c.Backpressure.Thresholds.High = 0.80
	}
	if c.Backpressure.Thresholds.Critical == 0 {
		c.Backpressure.Thresholds.Critical = 0.90
	}
	if c.Backpressure.CircuitBreaker.FailureThreshold == 0 {
		c.Backpressure.CircuitBreaker.FailureThreshold = 5
	}
	if c.Backpressure.CircuitBreaker.SuccessThreshold == 0 {
		c.Backpressure.CircuitBreaker.SuccessThreshold = 3
	}
	if c.Backpressure.CircuitBreaker.TimeoutSeconds == 0 {
		c.Backpressure.CircuitBreaker.TimeoutSeconds = 30
	}
	if c.Backpressure.CircuitBreaker.HalfOpenMaxRequests == 0 {
		c.Backpressure.CircuitBreaker.HalfOpenMaxRequests = 3
	}
	if c.Backpressure.RateLimiter.Rate == 0 {
		c.Backpressure.RateLimiter.Rate = 10000
	}
	if c.Backpressure.RateLimiter.Burst == 0 {
		c.Backpressure.RateLimiter.Burst = 1000
	}
	if c.Backpressure.ClientRateLimiter.Rate == 0 {
		c.Backpressure.ClientRateLimiter.Rate = 1000
	}
	if c.Backpressure.ClientRateLimiter.Burst == 0 {
		c.Backpressure.ClientRateLimiter.Burst = 100
	}
	if c.Backpressure.ClientRateLimiter.MaxClients == 0 {
		c.Backpressure.ClientRateLimiter.MaxClients = 10000
	}
	if c.Backpressure.ClientRateLimiter.CleanupIntervalSeconds == 0 {
		c.Backpressure.ClientRateLimiter.CleanupIntervalSeconds = 60
	}
	if c.Backpressure.LoadShedder.DefaultPriority == "" {
		c.Backpressure.LoadShedder.DefaultPriority = "medium"
	}

	if c.Logging.Level == "" {
		c.Logging.Level = "info"
	}
	if c.Logging.Format == "" {
		c.Logging.Format = "json"
	}

	if c.Shutdown.TimeoutSeconds == 0 {
		c.Shutdown.TimeoutSeconds = 30
	}
	if c.Shutdown.ComponentTimeoutSeconds == 0 {
		c.Shutdown.ComponentTimeoutSeconds = 10
	}
	if c.Shutdown.DrainTimeoutSeconds == 0 {
		c.Shutdown.DrainTimeoutSeconds = 15
	}
	if c.Shutdown.ForceExitTimeoutSeconds == 0 {
		c.Shutdown.ForceExitTimeoutSeconds = 5
	}
	if c.Shutdown.Drain.PollIntervalMs == 0 {
		c.Shutdown.Drain.PollIntervalMs = 100
	}
	// Per-component defaults
	if c.Shutdown.Components.HTTPServer.TimeoutSeconds == 0 {
		c.Shutdown.Components.HTTPServer.TimeoutSeconds = 5
		c.Shutdown.Components.HTTPServer.Critical = true
	}
	if c.Shutdown.Components.Broker.TimeoutSeconds == 0 {
		c.Shutdown.Components.Broker.TimeoutSeconds = 10
		c.Shutdown.Components.Broker.Critical = true
	}
	if c.Shutdown.Components.Processor.TimeoutSeconds == 0 {
		c.Shutdown.Components.Processor.TimeoutSeconds = 10
	}
	if c.Shutdown.Components.Delivery.TimeoutSeconds == 0 {
		c.Shutdown.Components.Delivery.TimeoutSeconds = 5
	}
	if c.Shutdown.Components.Metrics.TimeoutSeconds == 0 {
		c.Shutdown.Components.Metrics.TimeoutSeconds = 3
	}
	if c.Shutdown.Components.Backpressure.TimeoutSeconds == 0 {
		c.Shutdown.Components.Backpressure.TimeoutSeconds = 3
	}
	if c.Shutdown.Components.Analytics.TimeoutSeconds == 0 {
		c.Shutdown.Components.Analytics.TimeoutSeconds = 5
	}

	// Phase 5: Delivery defaults
	if c.Delivery.WebSocket.ReadBufferSize == 0 {
		c.Delivery.WebSocket.ReadBufferSize = 1024
	}
	if c.Delivery.WebSocket.WriteBufferSize == 0 {
		c.Delivery.WebSocket.WriteBufferSize = 1024
	}
	if len(c.Delivery.WebSocket.AllowedOrigins) == 0 {
		c.Delivery.WebSocket.AllowedOrigins = []string{"*"}
	}
	if c.Delivery.WebSocket.HandshakeTimeout == 0 {
		c.Delivery.WebSocket.HandshakeTimeout = 10
	}
	if c.Delivery.Consumer.MaxConsumers == 0 {
		c.Delivery.Consumer.MaxConsumers = 100
	}
	if c.Delivery.Consumer.StaleTimeout == 0 {
		c.Delivery.Consumer.StaleTimeout = 300
	}
	if c.Delivery.Consumer.CleanupInterval == 0 {
		c.Delivery.Consumer.CleanupInterval = 60
	}
	if c.Delivery.Consumer.SendBufferSize == 0 {
		c.Delivery.Consumer.SendBufferSize = 256
	}
	if c.Delivery.Consumer.WriteTimeout == 0 {
		c.Delivery.Consumer.WriteTimeout = 10
	}
	if c.Delivery.Consumer.ReadTimeout == 0 {
		c.Delivery.Consumer.ReadTimeout = 60
	}
	if c.Delivery.Consumer.PingInterval == 0 {
		c.Delivery.Consumer.PingInterval = 30
	}
	if c.Delivery.Consumer.PongTimeout == 0 {
		c.Delivery.Consumer.PongTimeout = 10
	}
	if c.Delivery.Consumer.MaxMessageSize == 0 {
		c.Delivery.Consumer.MaxMessageSize = 65536
	}
	if c.Delivery.Broadcaster.DeliveryTimeout == 0 {
		c.Delivery.Broadcaster.DeliveryTimeout = 5
	}
	if c.Delivery.Broadcaster.MaxRetries == 0 {
		c.Delivery.Broadcaster.MaxRetries = 3
	}
	if c.Delivery.Broadcaster.RetryDelay == 0 {
		c.Delivery.Broadcaster.RetryDelay = 1
	}
	if c.Delivery.Broadcaster.StatsInterval == 0 {
		c.Delivery.Broadcaster.StatsInterval = 10
	}

	// Phase 8: Analytics defaults
	if c.Analytics.Store.MaxRules == 0 {
		c.Analytics.Store.MaxRules = 50
	}
	if c.Analytics.Store.MaxGroupsPerRule == 0 {
		c.Analytics.Store.MaxGroupsPerRule = 1000
	}
	if c.Analytics.Store.MaxValuesPerBucket == 0 {
		c.Analytics.Store.MaxValuesPerBucket = 1000
	}
	if c.Analytics.Store.ExpirationIntervalSeconds == 0 {
		c.Analytics.Store.ExpirationIntervalSeconds = 10
	}
}

// Validate checks if configuration is valid
func (c *Config) Validate() error {
	if c.Server.Port < 1 || c.Server.Port > 65535 {
		return fmt.Errorf("invalid server port: %d", c.Server.Port)
	}

	if c.Broker.BufferSize < 1 {
		return fmt.Errorf("broker buffer size must be positive")
	}

	if c.Workers.PoolSize < 1 {
		return fmt.Errorf("worker pool size must be positive")
	}

	validStrategies := map[string]bool{
		"block":       true,
		"drop_oldest": true,
		"drop_newest": true,
		"reject":      true,
		"adaptive":    true,
	}
	if !validStrategies[c.Backpressure.Strategy] {
		return fmt.Errorf("invalid backpressure strategy: %s", c.Backpressure.Strategy)
	}

	validLevels := map[string]bool{
		"debug": true,
		"info":  true,
		"warn":  true,
		"error": true,
	}
	if !validLevels[c.Logging.Level] {
		return fmt.Errorf("invalid log level: %s", c.Logging.Level)
	}

	return nil
}
