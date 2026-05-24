package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/wildberries/search-trending/internal/consumer"
	"github.com/wildberries/search-trending/internal/metrics"
	"github.com/wildberries/search-trending/internal/stoplist"
	"github.com/wildberries/search-trending/internal/topn"
)

const maxRequestBodySize = 1024

type Handler struct {
	engine   *topn.Engine
	stoplist *stoplist.StopList
	metrics  *metrics.Metrics
	consumer *consumer.Consumer
	logger   *slog.Logger
}

func NewHandler(engine *topn.Engine, sl *stoplist.StopList, met *metrics.Metrics, cons *consumer.Consumer, logger *slog.Logger) *Handler {
	return &Handler{
		engine:   engine,
		stoplist: sl,
		metrics:  met,
		consumer: cons,
		logger:   logger,
	}
}

func (h *Handler) Router() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /api/v1/trending", h.withRecovery(h.getTrending))
	mux.HandleFunc("GET /api/v1/stoplist", h.withRecovery(h.getStoplist))
	mux.HandleFunc("POST /api/v1/stoplist", h.withRecovery(h.addToStoplist))
	mux.HandleFunc("DELETE /api/v1/stoplist/{word...}", h.withRecovery(h.removeFromStoplist))
	mux.HandleFunc("GET /health", h.withRecovery(h.health))
	mux.HandleFunc("GET /ready", h.withRecovery(h.ready))
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.Handle("GET /", http.FileServer(http.Dir("static")))

	return mux
}

func (h *Handler) withRecovery(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if err := recover(); err != nil {
				h.logger.Error("panic in handler", "error", err, "path", r.URL.Path)
				http.Error(w, "internal server error", http.StatusInternalServerError)
			}
		}()
		next(w, r)
	}
}

func (h *Handler) getTrending(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	h.metrics.IncTopNRequests()

	limit := 10
	if l := r.URL.Query().Get("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 && n <= 100 {
			limit = n
		}
	}

	stopWords := h.stoplist.GetWords()
	matcher := topn.NewStopMatcher(stopWords)
	result := h.engine.TopNWithHot(limit, matcher)

	type trendingItem struct {
		Query string `json:"query"`
		Count int64  `json:"count"`
		Hot   bool   `json:"hot"`
	}

	items := make([]trendingItem, len(result.Items))
	for i, item := range result.Items {
		_, isHot := result.HotQueries[item.Query]
		items[i] = trendingItem{
			Query: item.Query,
			Count: item.Count,
			Hot:   isHot,
		}
	}

	h.metrics.ObserveTopNLatency(time.Since(start).Seconds())

	writeJSON(w, http.StatusOK, map[string]any{
		"trending": items,
		"limit":    limit,
		"window":   "5m",
	})
}

func (h *Handler) getStoplist(w http.ResponseWriter, r *http.Request) {
	words := h.stoplist.List()
	writeJSON(w, http.StatusOK, map[string]any{
		"words": words,
		"count": len(words),
	})
}

func (h *Handler) addToStoplist(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodySize)

	var req struct {
		Word string `json:"word"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
		return
	}
	if req.Word == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "word is required"})
		return
	}

	added := h.stoplist.Add(req.Word)
	h.metrics.SetStoplistSize(len(h.stoplist.List()))

	status := http.StatusCreated
	msg := "added"
	if !added {
		status = http.StatusOK
		msg = "already exists"
	}
	writeJSON(w, status, map[string]string{"status": msg, "word": req.Word})
}

func (h *Handler) removeFromStoplist(w http.ResponseWriter, r *http.Request) {
	rawWord := r.PathValue("word")
	if rawWord == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "word is required"})
		return
	}

	word, err := url.PathUnescape(rawWord)
	if err != nil {
		word = rawWord
	}

	removed := h.stoplist.Remove(word)
	h.metrics.SetStoplistSize(len(h.stoplist.List()))

	if !removed {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "word not found in stop list"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "removed", "word": word})
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":       "ok",
		"total_events": h.engine.TotalEvents(),
	})
}

func (h *Handler) ready(w http.ResponseWriter, r *http.Request) {
	natsOk := h.consumer != nil && h.consumer.IsConnected()

	status := "ready"
	httpStatus := http.StatusOK
	if !natsOk {
		status = "not_ready"
		httpStatus = http.StatusServiceUnavailable
	}

	writeJSON(w, httpStatus, map[string]any{
		"status": status,
		"nats":   natsOk,
	})
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	buf, err := json.Marshal(data)
	if err != nil {
		return
	}
	w.Write(buf)
}
