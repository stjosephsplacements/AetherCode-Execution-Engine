package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime/debug"

	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/auth"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/config"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/db"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/gateway"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/logging"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/metrics"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/queue"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/ratelimit"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/sandbox"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/worker"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/migrations"
)

func main() {
	cfg := config.Load()
	if err := cfg.Validate(); err != nil {
		fmt.Fprintf(os.Stderr, "fatal: %v\n", err)
		os.Exit(1)
	}

	slog.SetDefault(slog.New(logging.NewHandler(cfg.LogFormat, parseLogLevel(cfg.LogLevel), os.Stderr)))

	// Apply sandbox output size limits.
	sandbox.StdoutMax = cfg.SandboxStdoutMaxBytes
	sandbox.StderrMax = cfg.SandboxStderrMaxBytes

	// Apply Go runtime tuning before any goroutines are spawned.
	prev := debug.SetGCPercent(cfg.GOGC)
	slog.Debug("gc tuning", "GOGC", cfg.GOGC, "previous", prev)
	if cfg.GOMEMLIMIT > 0 {
		debug.SetMemoryLimit(cfg.GOMEMLIMIT)
		slog.Debug("gc tuning", "GOMEMLIMIT", cfg.GOMEMLIMIT)
	}

	slog.Info("aethercode-exec starting",
		"gateway", cfg.GatewayAddr,
		"workers", cfg.WorkerCount,
		"job_timeout", cfg.JobTimeout,
		"log_format", cfg.LogFormat,
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Sandbox client
	judge := sandbox.NewClient(cfg.JudgeURL, cfg.JudgeToken)
	if err := judge.Ping(ctx); err != nil {
		slog.Error("go-judge not reachable", "url", cfg.JudgeURL, "err", err)
		os.Exit(1)
	}
	slog.Info("go-judge connected", "url", cfg.JudgeURL)

	// Database
	pool, err := db.ConnectWithMaxConns(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		slog.Error("database connection failed", "err", err)
		os.Exit(1)
	}
	slog.Info("database connected")

	if err := db.Migrate(ctx, pool, migrations.FS); err != nil {
		slog.Error("migration failed", "err", err)
		os.Exit(1)
	}
	slog.Info("migrations applied")

	// Redis
	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.RedisAddr,
		Password:     cfg.RedisPassword,
		PoolSize:     cfg.RedisPool,
		MinIdleConns: cfg.RedisMinIdle,
	})
	if err := rdb.Ping(ctx).Err(); err != nil {
		slog.Error("redis connection failed", "addr", cfg.RedisAddr, "err", err)
		os.Exit(1)
	}
	slog.Info("redis connected", "addr", cfg.RedisAddr)

	submitStream := queue.NewStream(rdb, cfg.SubmitStreamName, cfg.ConsumerGroup)
	runStream := queue.NewStream(rdb, cfg.RunStreamName, cfg.ConsumerGroup)
	bulkStream := queue.NewStream(rdb, cfg.BulkStreamName, cfg.ConsumerGroup)

	dualConsumer := queue.NewTieredConsumer(rdb, cfg.SubmitStreamName, cfg.RunStreamName, cfg.BulkStreamName, cfg.ConsumerGroup, cfg.SubmitWeight, cfg.BulkWeight, cfg.BlockReadTimeout)
	if err := dualConsumer.CreateGroups(ctx); err != nil {
		slog.Error("redis stream group creation failed", "err", err)
		os.Exit(1)
	}
	slog.Info("redis streams ready",
		"submit", cfg.SubmitStreamName, "run", cfg.RunStreamName, "bulk", cfg.BulkStreamName,
		"group", cfg.ConsumerGroup, "submit_weight", cfg.SubmitWeight, "bulk_weight", cfg.BulkWeight)

	pubsub := queue.NewPubSubWithKey(rdb, cfg.WebhookMasterKey)

	// Workers (dual-consumer weighted fair queuing)
	var workerWg sync.WaitGroup
	w := worker.New(pool, judge, dualConsumer, pubsub, cfg.JobTimeout, cfg.TestParallelism, cfg.CompileCacheTTL)
	w.Start(ctx, cfg.WorkerCount, &workerWg)

	// Reclaimer — picks up stuck messages every 30s
	dualConsumer.StartReclaimer(ctx, &workerWg, w.ProcessFunc())

	// Drain legacy single stream if it has remaining messages
	queue.DrainLegacyStream(ctx, &workerWg, rdb, cfg.StreamName, cfg.ConsumerGroup, w.ProcessFunc())

	// Background goroutines tracked so shutdown waits for them before pool.Close().
	var bgWg sync.WaitGroup

	bgWg.Add(1)
	go func() {
		defer bgWg.Done()
		scrapeQueueDepth(ctx, rdb, cfg.SubmitStreamName, cfg.RunStreamName, cfg.BulkStreamName)
	}()

	bgWg.Add(1)
	go func() {
		defer bgWg.Done()
		reapOrphans(ctx, pool, rdb, runStream)
	}()

	if cfg.DBRetentionDays > 0 {
		bgWg.Add(1)
		go func() {
			defer bgWg.Done()
			pruneRetention(ctx, pool, cfg.DBRetentionDays)
		}()
	}

	// Rate limiters
	rl := ratelimit.New(rdb, cfg.RateLimitPerMinute, cfg.RateLimitBurst)
	var unauthRL *ratelimit.Limiter
	if cfg.RateLimitUnauthPerMinute > 0 {
		unauthRL = ratelimit.New(rdb, cfg.RateLimitUnauthPerMinute, cfg.RateLimitUnauthBurst)
		slog.Info("unauth IP rate limiting enabled", "per_minute", cfg.RateLimitUnauthPerMinute, "burst", cfg.RateLimitUnauthBurst)
	}

	trustedProxies := gateway.ParseTrustedProxies(cfg.TrustedProxies)
	if len(trustedProxies) > 0 {
		slog.Info("trusted proxies configured", "count", len(trustedProxies))
	}

	// HTTP Gateway
	mux := http.NewServeMux()
	h := gateway.NewTieredHandler(pool, submitStream, runStream, bulkStream, pubsub, judge, rdb, rl, unauthRL, cfg.AdmissionMaxQueueDepth, cfg.WorkerCount, trustedProxies)
	h.SetExecutionPolicy(cfg.AuthEnabled && !cfg.AllowUnauth, cfg.JobTimeout)
	h.Register(mux)
	h.StartLanguageProbe(ctx, 5*time.Minute)

	var handler http.Handler = mux

	// Auth (innermost — runs closest to the handler)
	if cfg.AuthEnabled {
		var appPool *pgxpool.Pool
		if cfg.DatabaseAppURL != "" {
			var appErr error
			appPool, appErr = db.ConnectAppRole(ctx, cfg.DatabaseAppURL)
			if appErr != nil {
				slog.Error("app-role database connection failed", "err", appErr)
				os.Exit(1)
			}
			defer appPool.Close()
			h.SetAppPool(appPool)
			slog.Info("app-role pool connected")
		}
		authMw, err := auth.NewMiddleware(cfg.OIDCIssuer, cfg.OIDCJWKSURL, cfg.OIDCAudience, pool, appPool)
		if err != nil {
			slog.Error("auth middleware init failed", "err", err)
			os.Exit(1)
		}
		defer authMw.Close()
		handler = authMw.Wrap(handler)
		slog.Info("auth enabled", "issuer", cfg.OIDCIssuer)
	}

	// CORS (must be outside auth so OPTIONS preflight works without a token)
	cors := gateway.NewCORS(cfg.CORSAllowedOrigins)
	// The WebSocket handshake is not subject to CORS: it refuses cross-origin
	// requests unless the same allowlist is handed to it as host patterns.
	h.SetWSCrossOriginPatterns(cors.OriginPatterns())
	handler = cors.Wrap(handler)

	// Gzip: decompress inbound bodies; compress JSON responses (SSE excluded).
	handler = gateway.GzipDecompressMiddleware(handler)
	handler = gateway.GzipResponseMiddleware(handler)

	// Request logging (outermost — captures everything including CORS and auth)
	handler = gateway.LoggingMiddleware(handler)

	srv := &http.Server{
		Addr:              cfg.GatewayAddr,
		Handler:           handler,
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      0, // SSE streams are long-lived
		IdleTimeout:       120 * time.Second,
		ConnState: func(c net.Conn, state http.ConnState) {
			if state == http.StateNew {
				if tcpConn, ok := c.(*net.TCPConn); ok {
					_ = tcpConn.SetNoDelay(true)
				}
			}
		},
	}

	go func() {
		slog.Info("gateway listening", "addr", cfg.GatewayAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("gateway error", "err", err)
			stop() // cancel the root context, triggering graceful shutdown
		}
	}()

	// Debug/pprof server (localhost only)
	debugMux := http.NewServeMux()
	debugMux.HandleFunc("/debug/pprof/", pprof.Index)
	debugMux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	debugMux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	debugMux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	debugMux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	debugMux.Handle("/metrics", promhttp.Handler())
	debugSrv := &http.Server{
		Addr:              "127.0.0.1:6060",
		Handler:           debugMux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		slog.Info("debug/pprof listening", "addr", "127.0.0.1:6060")
		if err := debugSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("debug server error", "err", err)
		}
	}()

	<-ctx.Done()
	slog.Info("shutting down")

	// Phase 1: Stop workers from picking new jobs. Workers already processing
	// will finish, publish VERDICTs, and SSE clients will receive them.
	// ctx is already cancelled — workers' Consume loops will exit.
	slog.Info("waiting for in-flight jobs to complete")
	workerDone := make(chan struct{})
	go func() {
		workerWg.Wait()
		close(workerDone)
	}()

	// Give workers up to 120s to drain (jobTimeout 90s + writeCtx 15s + margin)
	const workerDrainTimeout = 120 * time.Second
	workerDeadline := time.NewTimer(workerDrainTimeout)
	select {
	case <-workerDone:
		slog.Info("all workers stopped")
	case <-workerDeadline.C:
		slog.Warn("worker drain timeout, proceeding with shutdown")
	}
	workerDeadline.Stop()

	// Wait for background goroutines (scraper, reaper) — they exit quickly
	// once ctx is cancelled, but we must wait before pool.Close().
	bgWg.Wait()

	// Phase 2: Shut down HTTP servers. In-flight SSE connections get a
	// brief window to flush their final events before close.
	debugCtx, debugCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer debugCancel()
	debugSrv.Shutdown(debugCtx) //nolint:errcheck // best-effort shutdown

	srvCtx, srvCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer srvCancel()
	srv.Shutdown(srvCtx) //nolint:errcheck // best-effort shutdown

	pubsub.Wait() // drain Subscribe goroutines before rdb.Close()

	// Explicit ordered resource teardown: all consumers are gone before their pools close.
	rdb.Close()  //nolint:errcheck // best-effort: all consumers drained, so a close error is non-actionable at shutdown
	pool.Close() //nolint:errcheck // best-effort: all consumers drained, so a close error is non-actionable at shutdown
}

func parseLogLevel(s string) slog.Level {
	switch s {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func pruneRetention(ctx context.Context, pool *pgxpool.Pool, retentionDays int) {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n, err := db.PruneRetentionEligible(ctx, pool, retentionDays)
			if err != nil {
				if ctx.Err() == nil {
					slog.Error("retention pruner: failed", "err", err)
				}
				continue
			}
			if n > 0 {
				slog.Info("retention pruner: deleted submissions", "count", n, "retention_days", retentionDays)
			}
		}
	}
}

func reapOrphans(ctx context.Context, pool *pgxpool.Pool, rdb *redis.Client, runStream *queue.Stream) {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	dispatchTicker := time.NewTicker(5 * time.Second)
	defer dispatchTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-dispatchTicker.C:
			due, err := db.DueDispatches(ctx, pool)
			if err != nil {
				slog.Warn("durable dispatch lookup failed", "err", err)
				continue
			}
			for _, job := range due {
				stream := queue.NewStream(rdb, job.Stream, runStream.GroupName())
				claimed, err := rdb.SetNX(ctx, "ac:dispatch:"+job.ID, "1", 45*time.Second).Result()
				if err != nil {
					slog.Warn("durable dispatch dedupe failed", "submission_id", job.ID, "err", err)
					continue
				}
				if !claimed {
					continue
				}
				if err := stream.Enqueue(ctx, job.ID); err != nil {
					_ = rdb.Del(ctx, "ac:dispatch:"+job.ID).Err()
					slog.Warn("durable dispatch failed", "submission_id", job.ID, "err", err)
				}
			}
		case <-ticker.C:
			orphans, err := db.OrphanedSubmissions(ctx, pool)
			if err != nil {
				if ctx.Err() == nil {
					slog.Error("orphan reaper: query failed", "err", err)
				}
				continue
			}
			for _, id := range orphans {
				if err := runStream.Enqueue(ctx, id.String()); err != nil {
					slog.Error("orphan reaper: re-enqueue failed", "submission_id", id, "err", err)
					continue
				}
				if err := db.TouchSubmissionUpdatedAt(ctx, pool, id); err != nil {
					slog.Error("orphan reaper: touch updated_at failed", "submission_id", id, "err", err)
				}
				slog.Warn("orphan reaper: re-enqueued stuck submission", "submission_id", id)
			}
		}
	}
}

func scrapeQueueDepth(ctx context.Context, rdb *redis.Client, streams ...string) {
	scrape := func() {
		for _, stream := range streams {
			if stream == "" {
				continue
			}
			length, err := rdb.XLen(ctx, stream).Result()
			if err == nil {
				metrics.QueueDepth.WithLabelValues(stream).Set(float64(length))
			}
		}
		if length, err := rdb.XLen(ctx, "ac:dlq:poison").Result(); err == nil {
			metrics.DLQPoisonStreamDepth.Set(float64(length))
		}
	}
	scrape() // immediate first reading
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			scrape()
		}
	}
}
