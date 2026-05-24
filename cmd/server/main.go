package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/wildberries/search-trending/internal/api"
	"github.com/wildberries/search-trending/internal/config"
	"github.com/wildberries/search-trending/internal/consumer"
	"github.com/wildberries/search-trending/internal/metrics"
	"github.com/wildberries/search-trending/internal/stoplist"
	"github.com/wildberries/search-trending/internal/topn"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg := config.Load(logger)

	logger.Info("Starting search-trending service",
		"nats_url", cfg.NatsURL,
		"http_port", cfg.HTTPPort,
		"window", cfg.Window,
		"bucket_size", cfg.BucketSize,
		"anomaly_threshold", cfg.AnomalyThreshold,
	)

	sl := stoplist.New(cfg.StopListFile, logger)
	engine := topn.NewEngine(cfg.Window, cfg.BucketSize, cfg.AnomalyThreshold)
	defer engine.Stop()
	met := metrics.New()

	cons, err := consumer.New(cfg.NatsURL, cfg.NatsSubject, engine, met, logger)
	if err != nil {
		logger.Error("Failed to create consumer", "error", err)
		os.Exit(1)
	}
	if err := cons.Start(); err != nil {
		logger.Error("Failed to start consumer", "error", err)
		os.Exit(1)
	}
	defer cons.Stop()

	handler := api.NewHandler(engine, sl, met, cons, logger)
	srv := &http.Server{
		Addr:              ":" + cfg.HTTPPort,
		Handler:           handler.Router(),
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		ReadHeaderTimeout: 2 * time.Second,
		MaxHeaderBytes:    1 << 16,
	}

	go func() {
		logger.Info("HTTP server listening", "port", cfg.HTTPPort)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("HTTP server error", "error", err)
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	sig := <-quit

	logger.Info("Shutting down", "signal", sig.String())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("Server shutdown error", "error", err)
	}
	logger.Info("Server stopped")
}
