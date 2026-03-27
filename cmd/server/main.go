// cmd/server/main.go
package main

import (
	"net/http"
	"os"
	"time"

	"streaming-platform-go/internal/analytics"
	"streaming-platform-go/internal/auth"
	"streaming-platform-go/internal/backpressure"
	"streaming-platform-go/internal/broker"
	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/delivery"
	"streaming-platform-go/internal/ingestion"
	"streaming-platform-go/internal/metrics"
	"streaming-platform-go/internal/models"
	"streaming-platform-go/internal/processor"
	"streaming-platform-go/internal/shutdown"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func main() {
	// Load configuration
	cfg, err := config.Load("configs/config.yaml")
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to load configuration")
	}

	// Initialize logger
	initLogger(cfg.Logging.Level, cfg.Logging.Format)

	log.Info().Msg("Starting Real-Time Data Streaming Platform")
	log.Info().
		Int("server_port", cfg.Server.Port).
		Int("broker_buffer", cfg.Broker.BufferSize).
		Int("max_streams", cfg.Broker.MaxStreams).
		Int("worker_pool", cfg.Workers.PoolSize).
		Msg("Configuration loaded")

	// Create the main event channel (Phase 2 - PRESERVED)
	eventChan := make(chan *models.Event, cfg.Broker.BufferSize)

	// Phase 8: Create analytics fan-out.
	// Ingestion writes to ingestChan; a goroutine fans out to both
	// eventChan (for the broker) and analyticsChan (for analytics).
	var ingestChan chan *models.Event
	var analyticsChan chan *models.Event
	if cfg.Analytics.Enabled {
		analyticsChan = make(chan *models.Event, cfg.Broker.BufferSize)
		ingestChan = make(chan *models.Event, cfg.Broker.BufferSize)
		go func() {
			for event := range ingestChan {
				// Forward to broker (blocking)
				eventChan <- event
				// Forward to analytics (non-blocking to avoid backpressure)
				select {
				case analyticsChan <- event:
				default:
				}
			}
		}()
	} else {
		ingestChan = eventChan
	}

	// =========================================================================
	// Phase 7: Initialize Backpressure Manager (NEW)
	// =========================================================================
	bpManager := initBackpressureManager(cfg)
	if err := bpManager.Start(); err != nil {
		log.Error().Err(err).Msg("Failed to start backpressure manager")
	}

	// Initialize HTTP server (Phase 2 - PRESERVED)
	// Use ingestChan which fans out to broker + analytics when analytics is enabled
	server := ingestion.NewServer(&cfg.Server, ingestChan)

	// Start server in goroutine (Phase 2 - PRESERVED)
	go func() {
		if err := server.Start(); err != nil && err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("HTTP server failed")
		}
	}()

	// =========================================================================
	// Phase 3: Initialize broker (NEW)
	// =========================================================================
	streamBroker := broker.NewBroker(&cfg.Broker, eventChan)
	if err := streamBroker.Start(); err != nil {
		log.Fatal().Err(err).Msg("Failed to start broker")
	}
	log.Info().Msg("Broker started successfully")

	// Phase 3: Monitor broker stats periodically (NEW)
	// This will be replaced by Phase 6 metrics
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()

		for range ticker.C {
			if !streamBroker.IsRunning() {
				return
			}
			stats := streamBroker.GetStats()
			log.Info().
				Interface("stats", stats).
				Msg("Broker statistics")
		}
	}()

	// Phase 4: Initialize processor pipeline (NEW)
	// Create a simple pipeline with filter and enricher as requested
	filterProc, err := processor.NewFilterProcessor(
		"filter_default",
		processor.FilterModeInclude,
		[]processor.FilterRule{}, // Empty rules = allow all (or check logic)
	)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to create filter processor")
	}

	enricherProc := processor.NewEnricherProcessor(
		"enricher_default",
		[]processor.EnrichRule{
			{Type: processor.EnrichAddTimestamp, Field: "processed_at"},
			{Type: processor.EnrichAddServerID, Field: "processing_server"},
		},
	)

	processingPipeline := processor.NewPipeline(filterProc, enricherProc)

	// Phase 4: Initialize Worker Pool Manager (NEW)
	poolManager := processor.NewPoolManager(
		processor.PoolManagerConfig{
			WorkersPerStream: 4,    // Requested: 4
			OutputBufferSize: 1000, // Requested: 1000
			AutoCreatePools:  true, // Requested: true
		},
		streamBroker,
		processingPipeline,
	)

	if err := poolManager.Start(); err != nil {
		log.Fatal().Err(err).Msg("Failed to start pool manager")
	}

	// TODO: Phase 5 - Initialize consumer manager

	// =========================================================================
	// Phase 5: Initialize Consumer Delivery (NEW)
	// =========================================================================

	// Step 9: Initialize subscription manager
	subscriptionManager := delivery.NewSubscriptionManager()
	log.Info().Msg("Subscription manager initialized")

	// Step 10: Initialize consumer manager
	consumerManager := delivery.NewConsumerManager(&cfg.Delivery.Consumer, subscriptionManager)
	if err := consumerManager.Start(); err != nil {
		log.Fatal().Err(err).Msg("Failed to start consumer manager")
	}
	log.Info().Msg("Consumer manager started")

	// Step 11-12: Initialize WebSocket handler and register /ws route
	wsHandler := delivery.NewWebSocketHandler(consumerManager, streamBroker, &cfg.Delivery.WebSocket)
	server.RegisterHandler("/ws", wsHandler)
	log.Info().Msg("WebSocket handler registered at /ws")

	// =========================================================================
	// JWT Authentication (Add-on)
	// =========================================================================
	userStore := auth.NewUserStore()
	jwtService := auth.NewJWTService("streamflow-secret-key-2024", "streamflow", 60)
	authHandler := auth.NewHandler(jwtService, userStore)

	// Register auth API routes
	authMux := http.NewServeMux()
	authHandler.RegisterRoutes(authMux)
	server.RegisterHandler("/auth/", authMux)

	// Serve login page
	server.RegisterHandler("/login", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, "web/static/login.html")
	}))

	log.Info().Msg("JWT authentication initialized (login at /login)")

	// Custom handler that serves index.html for / requests
	// This ensures the dashboard loads when users navigate to /
	dashboardHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			// Serve index.html for root path
			http.ServeFile(w, r, "web/static/index.html")
			return
		}
		// For other paths, use the file server
		fs := http.FileServer(http.Dir("web/static"))
		fs.ServeHTTP(w, r)
	})
	server.RegisterHandler("/", dashboardHandler)
	log.Info().Msg("Frontend dashboard registered at /")

	// Step 15-17: Initialize broadcaster and connect output channels
	broadcaster := delivery.NewBroadcaster(consumerManager, subscriptionManager, &cfg.Delivery.Broadcaster)

	// Connect Phase 4 output channels to broadcaster
	outputChannels := poolManager.GetAllOutputChannels()
	for streamID, outputChan := range outputChannels {
		broadcaster.AddStream(streamID, outputChan)
	}

	if err := broadcaster.Start(); err != nil {
		log.Fatal().Err(err).Msg("Failed to start broadcaster")
	}
	log.Info().Msg("Broadcaster started")

	// =========================================================================
	// Phase 6: Initialize Metrics & Observability
	// =========================================================================

	var metricsCollector *metrics.Collector
	var metricsReporter *metrics.Reporter

	if cfg.Metrics.Enabled {
		// 1. Create collector (which creates its own registry with prefix)
		collectorCfg := &metrics.CollectorConfig{
			Enabled:             cfg.Metrics.Collector.Enabled,
			CollectInterval:     time.Duration(cfg.Metrics.Collector.CollectIntervalMs) * time.Millisecond,
			Prefix:              cfg.Metrics.Collector.Prefix,
			HistorySize:         cfg.Metrics.Collector.HistorySize,
			EnableSystemMetrics: cfg.Metrics.Collector.EnableSystemMetrics,
		}
		metricsCollector = metrics.NewCollector(collectorCfg)
		registry := metricsCollector.GetRegistry()

		// 2. Register metric sources (components)
		metricsCollector.RegisterSource(server)
		metricsCollector.RegisterSource(streamBroker)
		metricsCollector.RegisterSource(poolManager)
		metricsCollector.RegisterSource(consumerManager)
		metricsCollector.RegisterSource(broadcaster)

		// 3. Create health checker
		healthChecker := metrics.NewHealthChecker(
			time.Duration(cfg.Metrics.Health.CheckTimeoutMs) * time.Millisecond,
		)
		healthChecker.Register(&metrics.MemoryHealthCheck{
			ThresholdMB: cfg.Metrics.Health.MemoryThresholdMB,
		})
		healthChecker.Register(&metrics.GoroutineHealthCheck{
			Threshold: cfg.Metrics.Health.GoroutineThreshold,
		})

		// 4. Create snapshot history
		snapshotHistory := metrics.NewSnapshotHistory(cfg.Metrics.Collector.HistorySize)

		// 5. Create exporter and register HTTP routes
		exporterCfg := &metrics.ExporterConfig{
			MetricsPath: cfg.Metrics.Exporter.Path,
			StatsPath:   cfg.Metrics.Exporter.StatsPath,
			HealthPath:  cfg.Metrics.Exporter.HealthPath,
		}
		exporter := metrics.NewExporter(metricsCollector, snapshotHistory, healthChecker, exporterCfg)
		exporterMux := http.NewServeMux()
		exporter.RegisterRoutes(exporterMux)

		// Register exporter routes on the ingestion server
		// Note: /health is already registered by ingestion server, use /metrics/health for detailed metrics health
		server.RegisterHandler("/metrics", exporterMux)
		server.RegisterHandler("/metrics/", exporterMux)
		server.RegisterHandler("/stats", exporterMux)
		server.RegisterHandler("/stats/", exporterMux)

		// 7. Create and inject metrics middleware
		metricsMw := metrics.NewMetricsMiddleware(registry)
		server.SetMetricsMiddleware(metricsMw.Wrap)

		// 8. Inject authentication middleware (Add-on)
		server.SetAuthMiddleware(authHandler.Middleware)

		// 9. Create reporter
		reporterCfg := &metrics.ReporterConfig{
			Enabled:          cfg.Metrics.Reporter.Enabled,
			Interval:         time.Duration(cfg.Metrics.Reporter.IntervalSeconds) * time.Second,
			IncludeStreams:   cfg.Metrics.Reporter.IncludeStreams,
			IncludeConsumers: cfg.Metrics.Reporter.IncludeConsumers,
			IncludeSystem:    cfg.Metrics.Reporter.IncludeSystem,
		}
		metricsReporter = metrics.NewReporter(metricsCollector, snapshotHistory, reporterCfg)

		// 9. Start collector and reporter
		if err := metricsCollector.Start(); err != nil {
			log.Error().Err(err).Msg("Failed to start metrics collector")
		} else {
			log.Info().Msg("Metrics collector started")
		}

		if cfg.Metrics.Reporter.Enabled {
			if err := metricsReporter.Start(); err != nil {
				log.Error().Err(err).Msg("Failed to start metrics reporter")
			} else {
				log.Info().Msg("Metrics reporter started")
			}
		}

		log.Info().
			Str("prefix", cfg.Metrics.Collector.Prefix).
			Int("history_size", cfg.Metrics.Collector.HistorySize).
			Bool("system_metrics", cfg.Metrics.Collector.EnableSystemMetrics).
			Msg("Phase 6: Metrics & Observability initialized")
	}

	// =========================================================================
	// Phase 8: Initialize Analytics Engine
	// =========================================================================

	var analyticsEngine *analytics.Engine
	if cfg.Analytics.Enabled {
		analyticsEngine = initAnalyticsEngine(cfg)

		if err := analyticsEngine.Start(); err != nil {
			log.Error().Err(err).Msg("Failed to start analytics engine")
		} else {
			log.Info().Msg("Analytics engine started")
		}

		// Feed events to analytics via the dedicated analytics channel.
		// A goroutine reads from analyticsChan and feeds to the store.
		if analyticsChan != nil {
			analyticsEngine.AddInputChannel("_ingest", analyticsChan)
		}

		// Register analytics HTTP routes
		queryEngine := analytics.NewQueryEngine(analyticsEngine.GetStore())
		analyticsHandler := analytics.NewHandler(analyticsEngine, queryEngine)
		analyticsMux := http.NewServeMux()
		analyticsHandler.RegisterRoutes(analyticsMux)
		server.RegisterHandler("/analytics/", analyticsMux)
		log.Info().Msg("Analytics API registered at /analytics/")

		// Register analytics as metric source
		if metricsCollector != nil {
			metricsCollector.RegisterSource(analyticsEngine)
		}

		log.Info().
			Bool("enabled", cfg.Analytics.Enabled).
			Int("rules", len(cfg.Analytics.Rules)).
			Msg("Phase 8: Analytics engine initialized")
	}

	log.Info().Msg("System initialized successfully")
	log.Info().Msg("Press Ctrl+C to shutdown")

	// =========================================================================
	// Phase 9: Coordinated Graceful Shutdown
	// =========================================================================

	// Build the drain manager for buffered event channels.
	drainCfg := &shutdown.DrainConfig{
		Timeout:      time.Duration(cfg.Shutdown.DrainTimeoutSeconds) * time.Second,
		PollInterval: time.Duration(cfg.Shutdown.Drain.PollIntervalMs) * time.Millisecond,
		LogProgress:  cfg.Shutdown.Drain.LogProgress,
	}
	drainManager := shutdown.NewDrainManager(drainCfg)
	drainManager.Register(shutdown.DrainableChannel{
		Name: "eventChan",
		Len:  func() int { return len(eventChan) },
	})
	if cfg.Analytics.Enabled {
		drainManager.Register(shutdown.DrainableChannel{
			Name: "ingestChan",
			Len:  func() int { return len(ingestChan) },
		})
		drainManager.Register(shutdown.DrainableChannel{
			Name: "analyticsChan",
			Len:  func() int { return len(analyticsChan) },
		})
	}

	// Build per-component timeouts from config.
	compTimeout := func(sec int) time.Duration {
		if sec > 0 {
			return time.Duration(sec) * time.Second
		}
		return time.Duration(cfg.Shutdown.ComponentTimeoutSeconds) * time.Second
	}

	// Register components in shutdown priority order (lower = shuts down first).
	registry := shutdown.NewComponentRegistry()

	// Priority 1: HTTP Server — stop accepting new requests first.
	registry.Register(shutdown.ComponentInfo{
		Component: server,
		Priority:  1,
		Timeout:   compTimeout(cfg.Shutdown.Components.HTTPServer.TimeoutSeconds),
		Critical:  cfg.Shutdown.Components.HTTPServer.Critical,
	})

	// Priority 2: Analytics Engine — stop processing before broker drains.
	if analyticsEngine != nil {
		registry.Register(shutdown.ComponentInfo{
			Component: analyticsEngine,
			Priority:  2,
			Timeout:   compTimeout(cfg.Shutdown.Components.Analytics.TimeoutSeconds),
			Critical:  cfg.Shutdown.Components.Analytics.Critical,
		})
	}

	// Priority 3: Broadcaster — stop delivering to consumers.
	registry.Register(shutdown.ComponentInfo{
		Component: broadcaster,
		Priority:  3,
		Timeout:   compTimeout(cfg.Shutdown.Components.Delivery.TimeoutSeconds),
		Critical:  cfg.Shutdown.Components.Delivery.Critical,
	})

	// Priority 4: Consumer Manager — disconnect all WebSocket clients.
	registry.Register(shutdown.ComponentInfo{
		Component: consumerManager,
		Priority:  4,
		Timeout:   compTimeout(cfg.Shutdown.Components.Delivery.TimeoutSeconds),
		Critical:  cfg.Shutdown.Components.Delivery.Critical,
	})

	// Priority 5: Pool Manager — drain all worker pools.
	registry.Register(shutdown.ComponentInfo{
		Component: poolManager,
		Priority:  5,
		Timeout:   compTimeout(cfg.Shutdown.Components.Processor.TimeoutSeconds),
		Critical:  cfg.Shutdown.Components.Processor.Critical,
	})

	// Priority 6: Broker — stop routing and close stream channels.
	registry.Register(shutdown.ComponentInfo{
		Component: streamBroker,
		Priority:  6,
		Timeout:   compTimeout(cfg.Shutdown.Components.Broker.TimeoutSeconds),
		Critical:  cfg.Shutdown.Components.Broker.Critical,
	})

	// Priority 7: Backpressure Manager — stop monitoring.
	registry.Register(shutdown.ComponentInfo{
		Component: bpManager,
		Priority:  7,
		Timeout:   compTimeout(cfg.Shutdown.Components.Backpressure.TimeoutSeconds),
		Critical:  cfg.Shutdown.Components.Backpressure.Critical,
	})

	// Priority 8 & 9: Metrics — final snapshot then stop collection.
	if metricsCollector != nil {
		registry.Register(shutdown.ComponentInfo{
			Component: metricsCollector,
			Priority:  8,
			Timeout:   compTimeout(cfg.Shutdown.Components.Metrics.TimeoutSeconds),
			Critical:  cfg.Shutdown.Components.Metrics.Critical,
		})
	}
	if metricsReporter != nil {
		registry.Register(shutdown.ComponentInfo{
			Component: metricsReporter,
			Priority:  9,
			Timeout:   compTimeout(cfg.Shutdown.Components.Metrics.TimeoutSeconds),
			Critical:  cfg.Shutdown.Components.Metrics.Critical,
		})
	}

	shutdownCfg := &shutdown.CoordinatorConfig{
		TotalTimeout:     time.Duration(cfg.Shutdown.TimeoutSeconds) * time.Second,
		ComponentTimeout: time.Duration(cfg.Shutdown.ComponentTimeoutSeconds) * time.Second,
		DrainTimeout:     time.Duration(cfg.Shutdown.DrainTimeoutSeconds) * time.Second,
		ForceExitTimeout: time.Duration(cfg.Shutdown.ForceExitTimeoutSeconds) * time.Second,
		LogProgress:      cfg.Shutdown.LogProgress,
	}

	coordinator := shutdown.NewCoordinator(registry, shutdownCfg, drainManager)
	signalHandler := shutdown.NewSignalHandler(coordinator, shutdownCfg)

	// Block until SIGINT/SIGTERM triggers graceful shutdown (or force exit on second signal).
	signalHandler.WaitForShutdown()

	// Post-shutdown: close channels and log final broker stats.
	// (This runs only when shutdown completed without a force exit.)
	if cfg.Analytics.Enabled {
		close(ingestChan) // Triggers fan-out goroutine to exit, which closes eventChan downstream
	} else {
		close(eventChan)
	}

	// Log final stats (from Phase 3)
	stats := streamBroker.GetStats()
	log.Info().
		Interface("final_stats", stats).
		Msg("Final broker statistics")

	// Phase 7: Log final backpressure stats
	bpStats := bpManager.GetStats()
	log.Info().
		Bool("bp_enabled", bpStats.Enabled).
		Str("bp_strategy", bpStats.ActiveStrategy).
		Msg("Final backpressure statistics")

	log.Info().Msg("Shutdown complete")
}

// initLogger initializes the zerolog logger (PRESERVED from Phase 1)
func initLogger(level, format string) {
	switch level {
	case "debug":
		zerolog.SetGlobalLevel(zerolog.DebugLevel)
	case "info":
		zerolog.SetGlobalLevel(zerolog.InfoLevel)
	case "warn":
		zerolog.SetGlobalLevel(zerolog.WarnLevel)
	case "error":
		zerolog.SetGlobalLevel(zerolog.ErrorLevel)
	default:
		zerolog.SetGlobalLevel(zerolog.InfoLevel)
	}

	if format == "text" {
		log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})
	}
}

// =========================================================================
// Phase 7: Backpressure Initialization Helper
// =========================================================================

// initBackpressureManager creates and configures the backpressure manager from config
func initBackpressureManager(cfg *config.Config) *backpressure.BackpressureManager {
	bp := &cfg.Backpressure

	// Build load shedder rules
	var rules []backpressure.PriorityRule
	for _, r := range bp.LoadShedder.Rules {
		rules = append(rules, backpressure.PriorityRule{
			Name:     r.Name,
			Field:    r.Field,
			Pattern:  r.Pattern,
			Priority: backpressure.ParseEventPriority(r.Priority),
		})
	}

	// Build shed policy
	shedPolicy := backpressure.DefaultShedPolicy()
	if bp.LoadShedder.Policy.BestEffortThreshold != "" {
		shedPolicy.BestEffortThreshold = parsePressureLevel(bp.LoadShedder.Policy.BestEffortThreshold)
	}
	if bp.LoadShedder.Policy.LowThreshold != "" {
		shedPolicy.LowThreshold = parsePressureLevel(bp.LoadShedder.Policy.LowThreshold)
	}
	if bp.LoadShedder.Policy.MediumThreshold != "" {
		shedPolicy.MediumThreshold = parsePressureLevel(bp.LoadShedder.Policy.MediumThreshold)
	}
	if bp.LoadShedder.Policy.HighThreshold != "" {
		shedPolicy.HighThreshold = parsePressureLevel(bp.LoadShedder.Policy.HighThreshold)
	}

	bpConfig := &backpressure.BackpressureConfig{
		Enabled:          bp.Enabled,
		Strategy:         bp.Strategy,
		MaxBufferPercent: bp.MaxBufferPercent,
		CheckIntervalMs:  bp.CheckIntervalMs,
		BlockTimeout:     time.Duration(bp.BlockTimeoutMs) * time.Millisecond,
		Thresholds: backpressure.NewPressureThresholds(
			bp.Thresholds.Low,
			bp.Thresholds.Medium,
			bp.Thresholds.High,
			bp.Thresholds.Critical,
		),
		CircuitBreaker: backpressure.CircuitBreakerConfig{
			FailureThreshold:    int64(bp.CircuitBreaker.FailureThreshold),
			SuccessThreshold:    int64(bp.CircuitBreaker.SuccessThreshold),
			Timeout:             time.Duration(bp.CircuitBreaker.TimeoutSeconds) * time.Second,
			HalfOpenMaxRequests: int64(bp.CircuitBreaker.HalfOpenMaxRequests),
		},
		RateLimiter: backpressure.RateLimiterConfig{
			Name:    "global",
			Rate:    bp.RateLimiter.Rate,
			Burst:   bp.RateLimiter.Burst,
			Enabled: bp.RateLimiter.Enabled,
		},
		ClientRateLimiter: backpressure.RateLimiterConfig{
			Name:    "client",
			Rate:    bp.ClientRateLimiter.Rate,
			Burst:   bp.ClientRateLimiter.Burst,
			Enabled: bp.ClientRateLimiter.Enabled,
		},
		LoadShedder: backpressure.LoadShedderConfig{
			Name:            "default",
			Enabled:         bp.LoadShedder.Enabled,
			PriorityRules:   rules,
			ShedPolicy:      shedPolicy,
			DefaultPriority: backpressure.ParseEventPriority(bp.LoadShedder.DefaultPriority),
		},
	}

	mgr := backpressure.NewBackpressureManager(bpConfig)

	log.Info().
		Bool("enabled", bp.Enabled).
		Str("strategy", bp.Strategy).
		Float64("max_buffer_percent", bp.MaxBufferPercent).
		Msg("Phase 7: Backpressure manager initialized")

	return mgr
}

// parsePressureLevel parses a string into a PressureLevel
func parsePressureLevel(s string) backpressure.PressureLevel {
	switch s {
	case "none":
		return backpressure.PressureNone
	case "low":
		return backpressure.PressureLow
	case "medium":
		return backpressure.PressureMedium
	case "high":
		return backpressure.PressureHigh
	case "critical":
		return backpressure.PressureCritical
	case "never":
		return backpressure.PressureLevel(100) // Never trigger
	default:
		return backpressure.PressureCritical
	}
}

// =========================================================================
// Phase 8: Analytics Initialization Helper
// =========================================================================

// initAnalyticsEngine creates and configures the analytics engine from config
func initAnalyticsEngine(cfg *config.Config) *analytics.Engine {
	ac := &cfg.Analytics

	engineCfg := &analytics.EngineConfig{
		Enabled: ac.Enabled,
		StoreConfig: analytics.StoreConfig{
			MaxRules:           ac.Store.MaxRules,
			MaxGroupsPerRule:   ac.Store.MaxGroupsPerRule,
			MaxValuesPerBucket: ac.Store.MaxValuesPerBucket,
			ExpirationInterval: time.Duration(ac.Store.ExpirationIntervalSeconds) * time.Second,
		},
		ExpirationInterval: time.Duration(ac.Store.ExpirationIntervalSeconds) * time.Second,
	}

	// Convert config rules to analytics rules
	for _, rc := range ac.Rules {
		rule := analytics.Rule{
			Name:        rc.Name,
			Description: rc.Description,
			Enabled:     true,
			Filter: analytics.RuleFilter{
				EventTypes: rc.Filter.EventTypes,
				StreamIDs:  rc.Filter.StreamIDs,
				TypePrefix: rc.Filter.TypePrefix,
			},
		}

		// Convert windows
		for _, wc := range rc.Windows {
			dur := parseDuration(wc.Duration)
			bucketSize := parseDuration(wc.BucketSize)
			sessionIdle := parseDuration(wc.SessionIdleTimeout)

			windowCfg := analytics.WindowConfig{
				Name:               wc.Name,
				Type:               analytics.WindowType(wc.Type),
				Duration:           dur,
				BucketSize:         bucketSize,
				SessionIdleTimeout: sessionIdle,
			}

			if windowCfg.Name == "" {
				windowCfg.Name = wc.Type + "_" + wc.Duration
			}

			rule.Windows = append(rule.Windows, windowCfg)
		}

		// Convert aggregators
		for _, aggCfg := range rc.Aggregators {
			rule.Aggregators = append(rule.Aggregators, analytics.AggregatorConfig{
				Name:       aggCfg.Name,
				Type:       analytics.AggregationType(aggCfg.Type),
				Field:      aggCfg.Field,
				Percentile: aggCfg.Percentile,
			})
		}

		// Convert group-by dimensions
		for _, dim := range rc.GroupBy {
			rule.GroupBy = append(rule.GroupBy, analytics.Dimension{
				Name:  dim.Name,
				Field: dim.Field,
			})
		}

		engineCfg.Rules = append(engineCfg.Rules, rule)
	}

	return analytics.NewEngine(engineCfg)
}

// parseDuration parses a human-friendly duration string (e.g., "1m", "30s", "1h")
func parseDuration(s string) time.Duration {
	if s == "" {
		return 0
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		log.Warn().Str("duration", s).Err(err).Msg("Failed to parse duration, using 0")
		return 0
	}
	return d
}
