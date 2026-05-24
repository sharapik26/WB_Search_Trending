package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/wildberries/search-trending/internal/metrics"
	"github.com/wildberries/search-trending/internal/stoplist"
	"github.com/wildberries/search-trending/internal/topn"
)

var testLogger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

func setupHandler(t *testing.T) (*Handler, *topn.Engine) {
	t.Helper()
	reg := prometheus.NewRegistry()
	engine := topn.NewEngine(5*time.Minute, 10*time.Second, 0)
	t.Cleanup(engine.Stop)
	sl := stoplist.New("", testLogger)
	met := metrics.New(reg)

	h := &Handler{
		engine:   engine,
		stoplist: sl,
		metrics:  met,
		consumer: nil, // will be set per test if needed
		logger:   testLogger,
	}
	return h, engine
}

func TestGetTrending_Empty(t *testing.T) {
	h, _ := setupHandler(t)

	req := httptest.NewRequest("GET", "/api/v1/trending?limit=5", nil)
	w := httptest.NewRecorder()
	h.getTrending(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}

	var resp map[string]any
	json.Unmarshal(w.Body.Bytes(), &resp)

	trending := resp["trending"].([]any)
	if len(trending) != 0 {
		t.Errorf("expected empty trending, got %d items", len(trending))
	}
}

func TestGetTrending_WithData(t *testing.T) {
	h, engine := setupHandler(t)
	now := time.Now()

	engine.Record("iphone 15", now)
	engine.Record("iphone 15", now)
	engine.Record("samsung", now)

	req := httptest.NewRequest("GET", "/api/v1/trending?limit=10", nil)
	w := httptest.NewRecorder()
	h.getTrending(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}

	var resp map[string]any
	json.Unmarshal(w.Body.Bytes(), &resp)

	trending := resp["trending"].([]any)
	if len(trending) != 2 {
		t.Fatalf("expected 2 items, got %d", len(trending))
	}

	first := trending[0].(map[string]any)
	if first["query"] != "iphone 15" {
		t.Errorf("expected first query 'iphone 15', got '%s'", first["query"])
	}
}

func TestGetTrending_LimitValidation(t *testing.T) {
	h, engine := setupHandler(t)
	now := time.Now()

	for i := 0; i < 20; i++ {
		engine.Record(strings.Repeat("q", i+1), now)
	}

	// limit=3
	req := httptest.NewRequest("GET", "/api/v1/trending?limit=3", nil)
	w := httptest.NewRecorder()
	h.getTrending(w, req)

	var resp map[string]any
	json.Unmarshal(w.Body.Bytes(), &resp)
	trending := resp["trending"].([]any)
	if len(trending) != 3 {
		t.Errorf("expected 3 items with limit=3, got %d", len(trending))
	}

	// invalid limit
	req = httptest.NewRequest("GET", "/api/v1/trending?limit=-1", nil)
	w = httptest.NewRecorder()
	h.getTrending(w, req)

	json.Unmarshal(w.Body.Bytes(), &resp)
	// Should use default (10)
	if resp["limit"] != float64(10) {
		t.Errorf("expected default limit 10, got %v", resp["limit"])
	}
}

func TestAddToStoplist(t *testing.T) {
	h, _ := setupHandler(t)

	body := strings.NewReader(`{"word": "test word"}`)
	req := httptest.NewRequest("POST", "/api/v1/stoplist", body)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.addToStoplist(w, req)

	if w.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", w.Code)
	}

	// Duplicate
	body = strings.NewReader(`{"word": "test word"}`)
	req = httptest.NewRequest("POST", "/api/v1/stoplist", body)
	w = httptest.NewRecorder()
	h.addToStoplist(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 for duplicate, got %d", w.Code)
	}
}

func TestAddToStoplist_EmptyWord(t *testing.T) {
	h, _ := setupHandler(t)

	body := strings.NewReader(`{"word": ""}`)
	req := httptest.NewRequest("POST", "/api/v1/stoplist", body)
	w := httptest.NewRecorder()
	h.addToStoplist(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", w.Code)
	}
}

func TestAddToStoplist_InvalidBody(t *testing.T) {
	h, _ := setupHandler(t)

	body := strings.NewReader(`not json`)
	req := httptest.NewRequest("POST", "/api/v1/stoplist", body)
	w := httptest.NewRecorder()
	h.addToStoplist(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", w.Code)
	}
}

func TestHealth(t *testing.T) {
	h, _ := setupHandler(t)

	req := httptest.NewRequest("GET", "/health", nil)
	w := httptest.NewRecorder()
	h.health(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}

	var resp map[string]any
	json.Unmarshal(w.Body.Bytes(), &resp)
	if resp["status"] != "ok" {
		t.Errorf("expected status 'ok', got '%s'", resp["status"])
	}
}

func TestContentType(t *testing.T) {
	h, _ := setupHandler(t)

	req := httptest.NewRequest("GET", "/api/v1/trending", nil)
	w := httptest.NewRecorder()
	h.getTrending(w, req)

	ct := w.Header().Get("Content-Type")
	if ct != "application/json; charset=utf-8" {
		t.Errorf("expected json content type, got '%s'", ct)
	}
}
