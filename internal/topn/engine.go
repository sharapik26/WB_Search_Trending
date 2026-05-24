package topn

import (
	"container/heap"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Engine struct {
	window           time.Duration
	bucketSize       time.Duration
	anomalyThreshold float64
	maxTimeDrift     time.Duration

	mu      sync.RWMutex
	buckets []*bucket

	totalEvents atomic.Int64
	stopCh      chan struct{}
}

type bucket struct {
	start  time.Time
	counts map[string]int64
}

type QueryCount struct {
	Query string `json:"query"`
	Count int64  `json:"count"`
}

type TrendingResult struct {
	Items      []QueryCount
	HotQueries map[string]struct{}
}

func NewEngine(window, bucketSize time.Duration, anomalyThreshold float64) *Engine {
	e := &Engine{
		window:           window,
		bucketSize:       bucketSize,
		anomalyThreshold: anomalyThreshold,
		maxTimeDrift:     30 * time.Second,
		buckets:          make([]*bucket, 0, int(window/bucketSize)+1),
		stopCh:           make(chan struct{}),
	}
	go e.cleanupLoop()
	return e
}

func (e *Engine) Stop() {
	close(e.stopCh)
}

func (e *Engine) cleanupLoop() {
	ticker := time.NewTicker(e.bucketSize)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			e.cleanup()
		case <-e.stopCh:
			return
		}
	}
}

func (e *Engine) Record(query string, ts time.Time) {
	normalized := normalizeQuery(query)
	if normalized == "" {
		return
	}

	now := time.Now()
	if ts.After(now.Add(e.maxTimeDrift)) {
		return
	}
	if ts.Before(now.Add(-e.window)) {
		return
	}

	e.totalEvents.Add(1)

	e.mu.Lock()
	b := e.currentBucket(ts)
	b.counts[normalized]++
	e.mu.Unlock()
}

func (e *Engine) TopNWithHot(n int, matcher *StopMatcher) TrendingResult {
	now := time.Now()
	cutoff := now.Add(-e.window)
	recentCutoff := now.Add(-3 * e.bucketSize)

	e.mu.RLock()
	defer e.mu.RUnlock()

	aggregated := make(map[string]int64)
	recentCounts := make(map[string]int64)
	olderCounts := make(map[string]int64)
	var latestBucketCounts map[string]int64
	var validBucketCount, recentBuckets, olderBuckets, olderForAnomalyCount int
	var latestTime time.Time

	anomalyOlderCounts := make(map[string]int64)

	for _, b := range e.buckets {
		if b.start.Add(e.bucketSize).Before(cutoff) {
			continue
		}
		validBucketCount++

		isLatest := b.start.After(latestTime)
		if isLatest {
			if latestBucketCounts != nil {
				olderForAnomalyCount++
				for q, c := range latestBucketCounts {
					anomalyOlderCounts[q] += c
				}
			}
			latestTime = b.start
			latestBucketCounts = b.counts
		} else {
			olderForAnomalyCount++
			for q, c := range b.counts {
				anomalyOlderCounts[q] += c
			}
		}

		isRecent := b.start.After(recentCutoff) || b.start.Equal(recentCutoff)
		if isRecent {
			recentBuckets++
		} else {
			olderBuckets++
		}

		for q, c := range b.counts {
			aggregated[q] += c
			if isRecent {
				recentCounts[q] += c
			} else {
				olderCounts[q] += c
			}
		}
	}

	anomalous := detectAnomalies(latestBucketCounts, anomalyOlderCounts, olderForAnomalyCount, validBucketCount, e.anomalyThreshold)
	hot := computeHotQueries(recentCounts, olderCounts, recentBuckets, olderBuckets)

	h := &minHeap{}
	heap.Init(h)

	for q, c := range aggregated {
		if matcher != nil && matcher.Matches(q) {
			continue
		}
		if _, isAnomaly := anomalous[q]; isAnomaly {
			continue
		}
		if h.Len() < n {
			heap.Push(h, QueryCount{Query: q, Count: c})
		} else if c > (*h)[0].Count {
			(*h)[0] = QueryCount{Query: q, Count: c}
			heap.Fix(h, 0)
		}
	}

	items := make([]QueryCount, h.Len())
	for i := len(items) - 1; i >= 0; i-- {
		items[i] = heap.Pop(h).(QueryCount)
	}

	return TrendingResult{Items: items, HotQueries: hot}
}

func (e *Engine) TotalEvents() int64 {
	return e.totalEvents.Load()
}

func (e *Engine) cleanup() {
	cutoff := time.Now().Add(-e.window)

	e.mu.Lock()
	defer e.mu.Unlock()

	n := 0
	for i := range e.buckets {
		if !e.buckets[i].start.Add(e.bucketSize).Before(cutoff) {
			e.buckets[n] = e.buckets[i]
			n++
		}
	}
	for i := n; i < len(e.buckets); i++ {
		e.buckets[i] = nil
	}
	e.buckets = e.buckets[:n]
}

func (e *Engine) currentBucket(ts time.Time) *bucket {
	bucketStart := ts.Truncate(e.bucketSize)

	if len(e.buckets) > 0 {
		last := e.buckets[len(e.buckets)-1]
		if last.start.Equal(bucketStart) {
			return last
		}
	}

	for _, b := range e.buckets {
		if b.start.Equal(bucketStart) {
			return b
		}
	}

	b := &bucket{start: bucketStart, counts: make(map[string]int64)}
	e.buckets = append(e.buckets, b)
	return b
}

func detectAnomalies(latestCounts map[string]int64, olderCounts map[string]int64, olderBucketCount, validBucketCount int, threshold float64) map[string]struct{} {
	anomalous := make(map[string]struct{})
	if threshold <= 0 || validBucketCount < 3 || latestCounts == nil || olderBucketCount == 0 {
		return anomalous
	}

	for q, currentCount := range latestCounts {
		avg := float64(olderCounts[q]) / float64(olderBucketCount)
		if avg < 1 {
			avg = 1
		}
		if float64(currentCount) > avg*threshold {
			anomalous[q] = struct{}{}
		}
	}
	return anomalous
}

func computeHotQueries(recentCounts, olderCounts map[string]int64, recentBuckets, olderBuckets int) map[string]struct{} {
	hot := make(map[string]struct{})
	if olderBuckets < 2 || recentBuckets == 0 {
		return hot
	}
	for q, recentTotal := range recentCounts {
		recentRate := float64(recentTotal) / float64(recentBuckets)
		olderRate := float64(olderCounts[q]) / float64(olderBuckets)
		if olderRate < 0.5 {
			olderRate = 0.5
		}
		if recentRate > olderRate*1.5 && recentTotal > 3 {
			hot[q] = struct{}{}
		}
	}
	return hot
}

func normalizeQuery(q string) string {
	return strings.ToLower(strings.TrimSpace(q))
}

type StopMatcher struct {
	words []string
}

func NewStopMatcher(stopWords map[string]struct{}) *StopMatcher {
	if len(stopWords) == 0 {
		return nil
	}
	words := make([]string, 0, len(stopWords))
	for w := range stopWords {
		words = append(words, w)
	}
	return &StopMatcher{words: words}
}

func (m *StopMatcher) Matches(query string) bool {
	for _, word := range m.words {
		if strings.Contains(query, word) {
			return true
		}
	}
	return false
}

type minHeap []QueryCount

func (h minHeap) Len() int           { return len(h) }
func (h minHeap) Less(i, j int) bool  { return h[i].Count < h[j].Count }
func (h minHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *minHeap) Push(x any)         { *h = append(*h, x.(QueryCount)) }
func (h *minHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}
