package topn

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestRecord_And_TopN(t *testing.T) {
	engine := NewEngine(5*time.Minute, 10*time.Second, 0)
	defer engine.Stop()
	now := time.Now()

	engine.Record("iPhone 15", now)
	engine.Record("iPhone 15", now)
	engine.Record("iPhone 15", now)
	engine.Record("Samsung Galaxy", now)
	engine.Record("Samsung Galaxy", now)
	engine.Record("AirPods", now)

	result := engine.TopNWithHot(2, nil)

	if len(result.Items) != 2 {
		t.Fatalf("expected 2 results, got %d", len(result.Items))
	}
	if result.Items[0].Query != "iphone 15" || result.Items[0].Count != 3 {
		t.Errorf("expected iphone 15:3, got %s:%d", result.Items[0].Query, result.Items[0].Count)
	}
	if result.Items[1].Query != "samsung galaxy" || result.Items[1].Count != 2 {
		t.Errorf("expected samsung galaxy:2, got %s:%d", result.Items[1].Query, result.Items[1].Count)
	}
}

func TestTopN_WithStopList_ExactMatch(t *testing.T) {
	engine := NewEngine(5*time.Minute, 10*time.Second, 0)
	defer engine.Stop()
	now := time.Now()

	engine.Record("banned word", now)
	engine.Record("banned word", now)
	engine.Record("banned word", now)
	engine.Record("good query", now)
	engine.Record("good query", now)

	matcher := NewStopMatcher(map[string]struct{}{"banned word": {}})
	result := engine.TopNWithHot(10, matcher)

	if len(result.Items) != 1 {
		t.Fatalf("expected 1 result, got %d", len(result.Items))
	}
	if result.Items[0].Query != "good query" {
		t.Errorf("expected 'good query', got '%s'", result.Items[0].Query)
	}
}

func TestTopN_WithStopList_SubstringMatch(t *testing.T) {
	engine := NewEngine(5*time.Minute, 10*time.Second, 0)
	defer engine.Stop()
	now := time.Now()

	engine.Record("чехол iphone", now)
	engine.Record("чехол iphone", now)
	engine.Record("чехол iphone", now)
	engine.Record("чехол samsung", now)
	engine.Record("чехол samsung", now)
	engine.Record("кроссовки nike", now)

	matcher := NewStopMatcher(map[string]struct{}{"чехол": {}})
	result := engine.TopNWithHot(10, matcher)

	if len(result.Items) != 1 {
		t.Fatalf("expected 1 result, got %d", len(result.Items))
	}
	if result.Items[0].Query != "кроссовки nike" {
		t.Errorf("expected 'кроссовки nike', got '%s'", result.Items[0].Query)
	}
}

func TestTopN_WindowExpiry(t *testing.T) {
	engine := NewEngine(1*time.Second, 200*time.Millisecond, 0)
	defer engine.Stop()

	// Beyond window — rejected by Record
	engine.Record("old query", time.Now().Add(-2*time.Second))
	engine.Record("new query", time.Now())

	result := engine.TopNWithHot(10, nil)

	if len(result.Items) != 1 {
		t.Fatalf("expected 1 result, got %d", len(result.Items))
	}
	if result.Items[0].Query != "new query" {
		t.Errorf("expected 'new query', got '%s'", result.Items[0].Query)
	}
}

func TestRecord_RejectsFutureTimestamp(t *testing.T) {
	engine := NewEngine(5*time.Minute, 10*time.Second, 0)
	defer engine.Stop()

	engine.Record("future query", time.Now().Add(5*time.Minute))

	result := engine.TopNWithHot(10, nil)
	if len(result.Items) != 0 {
		t.Errorf("expected 0 results for future timestamp, got %d", len(result.Items))
	}
}

func TestRecord_RejectsExpiredTimestamp(t *testing.T) {
	engine := NewEngine(5*time.Minute, 10*time.Second, 0)
	defer engine.Stop()

	engine.Record("old query", time.Now().Add(-10*time.Minute))

	if engine.TotalEvents() != 0 {
		t.Errorf("expected 0 total events, got %d", engine.TotalEvents())
	}
}

func TestNormalizeQuery(t *testing.T) {
	tests := []struct {
		input, expected string
	}{
		{"  iPhone 15  ", "iphone 15"},
		{"SAMSUNG", "samsung"},
		{"", ""},
		{"  ", ""},
	}
	for _, tt := range tests {
		if got := normalizeQuery(tt.input); got != tt.expected {
			t.Errorf("normalizeQuery(%q) = %q, want %q", tt.input, got, tt.expected)
		}
	}
}

func TestAnomalyDetection(t *testing.T) {
	engine := NewEngine(5*time.Minute, 10*time.Second, 3.0)
	defer engine.Stop()
	now := time.Now()

	for i := 0; i < 5; i++ {
		ts := now.Add(-time.Duration(i+1) * 10 * time.Second)
		engine.Record("normal query", ts)
		engine.Record("normal query", ts)
		engine.Record("spam query", ts)
	}

	for i := 0; i < 50; i++ {
		engine.Record("spam query", now)
	}
	engine.Record("normal query", now)
	engine.Record("normal query", now)

	result := engine.TopNWithHot(10, nil)
	for _, r := range result.Items {
		if r.Query == "spam query" {
			t.Errorf("spam query should have been filtered by anomaly detection")
		}
	}
}

func TestConcurrentAccess(t *testing.T) {
	engine := NewEngine(5*time.Minute, 10*time.Second, 0)
	defer engine.Stop()
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			engine.Record(fmt.Sprintf("query_%d", i%10), time.Now())
		}(i)
	}
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			engine.TopNWithHot(5, nil)
		}()
	}
	wg.Wait()

	result := engine.TopNWithHot(10, nil)
	if len(result.Items) == 0 {
		t.Error("expected some results after concurrent access")
	}
}

func TestCleanup(t *testing.T) {
	engine := NewEngine(1*time.Second, 200*time.Millisecond, 0)
	defer engine.Stop()

	engine.Record("new", time.Now())
	engine.cleanup()

	engine.mu.RLock()
	n := len(engine.buckets)
	engine.mu.RUnlock()

	if n != 1 {
		t.Errorf("expected 1 bucket after cleanup, got %d", n)
	}
}

func TestStopMatcher(t *testing.T) {
	matcher := NewStopMatcher(map[string]struct{}{
		"чехол": {},
		"порно": {},
	})

	tests := []struct {
		query    string
		expected bool
	}{
		{"чехол iphone", true},
		{"купить чехол samsung", true},
		{"порно", true},
		{"кроссовки nike", false},
		{"iphone 15", false},
	}
	for _, tt := range tests {
		if got := matcher.Matches(tt.query); got != tt.expected {
			t.Errorf("Matches(%q) = %v, want %v", tt.query, got, tt.expected)
		}
	}
}

func TestStopMatcher_Nil(t *testing.T) {
	if m := NewStopMatcher(map[string]struct{}{}); m != nil {
		t.Error("expected nil matcher for empty stop words")
	}
}

func BenchmarkRecord(b *testing.B) {
	engine := NewEngine(5*time.Minute, 10*time.Second, 0)
	defer engine.Stop()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			ts := time.Now().Add(-time.Duration(i%30) * time.Second)
			engine.Record(fmt.Sprintf("query_%d", i%1000), ts)
			i++
		}
	})
}

func BenchmarkTopNWithHot(b *testing.B) {
	engine := NewEngine(5*time.Minute, 10*time.Second, 0)
	defer engine.Stop()

	now := time.Now()
	for i := 0; i < 10000; i++ {
		ts := now.Add(-time.Duration(i%30) * 10 * time.Second)
		engine.Record(fmt.Sprintf("query_%d", i%500), ts)
	}

	matcher := NewStopMatcher(map[string]struct{}{
		"banned1": {}, "banned2": {}, "banned3": {},
	})

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			engine.TopNWithHot(10, matcher)
		}
	})
}
