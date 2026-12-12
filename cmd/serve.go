package cmd

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"alertengine/app/alert"
	"alertengine/app/daily"
	"alertengine/app/httpapi"
	"alertengine/app/market"
	"alertengine/app/rule"
	"alertengine/app/storage"
	"alertengine/app/stream"
)

type serveConfig struct {
	addr           string
	dataDir        string
	apiKey         string
	evalToken      string
	restURL        string
	feedURL        string
	credits        int
	shards         int
	fsync          bool
	alertsPerUser  int
	cacheMegabytes int
	debugAddr      string
}

func init() {
	cfg := &serveConfig{}
	serve := &cobra.Command{
		Use:   "serve",
		Short: "Run the engine: API, price feed and daily evaluation",
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg.apiKey = os.Getenv("TWELVEDATA_API_KEY")
			cfg.evalToken = os.Getenv("EVAL_TOKEN")
			return runServe(cmd.Context(), cfg)
		},
	}
	loadDotEnv(".env")
	f := serve.Flags()
	f.StringVar(&cfg.addr, "addr", envOr("ADDR", ":"+envOr("PORT", "8080")), "listen address")
	f.StringVar(&cfg.dataDir, "data", envOr("DATA_DIR", "data"), "directory for durable state")
	f.StringVar(&cfg.restURL, "rest-url", envOr("TWELVEDATA_REST_URL", "https://api.twelvedata.com"), "Twelve Data REST base URL")
	f.StringVar(&cfg.feedURL, "feed-url", envOr("TWELVEDATA_WS_URL", "wss://ws.twelvedata.com/v1/quotes/price"), "Twelve Data WebSocket URL")
	f.IntVar(&cfg.credits, "credits", envInt("TWELVEDATA_CREDITS_PER_MINUTE", 600), "API credits to spend per minute")
	f.IntVar(&cfg.shards, "shards", envInt("SHARDS", runtime.GOMAXPROCS(0)), "stream shards")
	f.BoolVar(&cfg.fsync, "fsync", envOr("FSYNC", "true") != "false", "fsync the state log on every alert commit")
	f.IntVar(&cfg.alertsPerUser, "alerts-per-user", envInt("ALERTS_PER_USER", 100000), "alerts kept per user")
	f.IntVar(&cfg.cacheMegabytes, "cache-mb", envInt("CACHE_MB", 256), "API response cache size in megabytes")
	f.StringVar(&cfg.debugAddr, "debug-addr", os.Getenv("DEBUG_ADDR"), "serve pprof on this address, for example 127.0.0.1:6060 (off when empty)")
	root.AddCommand(serve)
}

func runServe(ctx context.Context, cfg *serveConfig) error {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	slog.SetDefault(log)
	if cfg.apiKey == "" {
		log.Warn("TWELVEDATA_API_KEY is not set: the feed and daily data will not work")
	}
	if cfg.evalToken == "" {
		log.Warn("EVAL_TOKEN is not set: POST /eval/ticks will answer 401")
	}
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, err := storage.Open(filepath.Join(cfg.dataDir, "engine.log"), cfg.fsync)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	client := market.NewClient(market.Config{
		BaseURL: cfg.restURL, APIKey: cfg.apiKey, Logger: log,
		CreditsPerMinute: cfg.credits, InteractiveReserve: cfg.credits / 5,
		CacheBytes: cfg.cacheMegabytes << 20,
	})

	alertRepo := alert.NewRepository(store, cfg.alertsPerUser)
	if err := alertRepo.Load(); err != nil {
		return err
	}
	alerts := alert.NewService(alertRepo)

	streams, err := stream.NewService(store, alerts, max(cfg.shards, 1), log)
	if err != nil {
		return err
	}
	streams.Start(ctx)
	dailies := daily.NewService(client, alerts, store, log)

	rules := rule.NewService(rule.NewRepository(store), log)
	rules.Subscribe(streams)
	rules.Subscribe(dailies)
	if err := rules.Load(); err != nil {
		return err
	}

	streamWorker := stream.NewWorker(streams, client, cfg.feedURL, cfg.apiKey, log)
	go streamWorker.Run(ctx)
	go daily.NewWorker(dailies).Run(ctx)

	started := time.Now()
	status := func() any {
		logBytes, liveBytes, keys := store.Stats()
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		return map[string]any{
			"memory": map[string]any{
				"heap_mb": mem.HeapAlloc >> 20, "from_os_mb": mem.Sys >> 20,
				"gc_cycles": mem.NumGC, "goroutines": runtime.NumGoroutine(),
			},
			"uptime_seconds": int(time.Since(started).Seconds()),
			"pid":            os.Getpid(),
			"stream":         streams.Stats(),
			"feed":           streamWorker.Feed().Stats(),
			"market_api":     client.Stats(),
			"alerts_stored":  alerts.Count(),
			"store":          map[string]any{"log_bytes": logBytes, "live_bytes": liveBytes, "keys": keys},
		}
	}
	router := httpapi.New(log, status,
		rule.NewController(rules),
		alert.NewController(alerts),
		daily.NewController(dailies, rules),
		stream.NewController(streams, cfg.evalToken),
	)
	server := &http.Server{
		Addr:              cfg.addr,
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		WriteTimeout:      180 * time.Second, // a backtest may wait for the next credit minute
		IdleTimeout:       120 * time.Second,
	}
	if cfg.debugAddr != "" {
		go serveProfiles(cfg.debugAddr, log)
	}
	errs := make(chan error, 1)
	go func() { errs <- server.ListenAndServe() }()
	log.Info("engine listening", "addr", cfg.addr, "shards", cfg.shards, "data", cfg.dataDir)

	select {
	case err := <-errs:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// serveProfiles exposes the runtime profiles on their own listener, which is
// meant to stay on localhost: it is how the load test finds where time goes.
func serveProfiles(addr string, log *slog.Logger) {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	server := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	if err := server.ListenAndServe(); err != nil {
		log.Warn("profile listener stopped", "addr", addr, "error", err)
	}
}

// loadDotEnv sets variables from a KEY=VALUE file without overriding the
// environment, so secrets can live in an untracked .env during development.
func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(strings.TrimPrefix(key, "export "))
		value = strings.Trim(strings.TrimSpace(value), `"'`)
		if _, set := os.LookupEnv(key); !set {
			_ = os.Setenv(key, value)
		}
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if n, err := strconv.Atoi(os.Getenv(key)); err == nil {
		return n
	}
	return fallback
}
