package config

import (
	"log/slog"
	"os"
	"strconv"
	"time"
)

type Config struct {
	NatsURL          string
	NatsSubject      string
	HTTPPort         string
	Window           time.Duration
	BucketSize       time.Duration
	AnomalyThreshold float64
	StopListFile     string
}

func Load(logger *slog.Logger) *Config {
	return &Config{
		NatsURL:          getEnv("NATS_URL", "nats://localhost:4222"),
		NatsSubject:      getEnv("NATS_SUBJECT", "search.queries"),
		HTTPPort:         getEnv("HTTP_PORT", "8080"),
		Window:           getDuration("WINDOW", 5*time.Minute, logger),
		BucketSize:       getDuration("BUCKET_SIZE", 10*time.Second, logger),
		AnomalyThreshold: getFloat("ANOMALY_THRESHOLD", 5.0, logger),
		StopListFile:     getEnv("STOPLIST_FILE", "stoplist.txt"),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getDuration(key string, fallback time.Duration, logger *slog.Logger) time.Duration {
	if v := os.Getenv(key); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			logger.Warn("Invalid duration env var, using default", "key", key, "value", v, "default", fallback)
			return fallback
		}
		return d
	}
	return fallback
}

func getFloat(key string, fallback float64, logger *slog.Logger) float64 {
	if v := os.Getenv(key); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			logger.Warn("Invalid float env var, using default", "key", key, "value", v, "default", fallback)
			return fallback
		}
		return f
	}
	return fallback
}
