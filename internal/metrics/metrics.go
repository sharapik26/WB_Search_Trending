package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
)

type Metrics struct {
	consumedMessages prometheus.Counter
	consumeErrors    prometheus.Counter
	topnRequests     prometheus.Counter
	topnLatency      prometheus.Histogram
	stoplistSize     prometheus.Gauge
}

func New(reg ...prometheus.Registerer) *Metrics {
	var r prometheus.Registerer
	if len(reg) > 0 && reg[0] != nil {
		r = reg[0]
	} else {
		r = prometheus.DefaultRegisterer
	}

	m := &Metrics{
		consumedMessages: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "search_trending_consumed_messages_total",
			Help: "Total number of search events consumed from NATS",
		}),
		consumeErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "search_trending_consume_errors_total",
			Help: "Total number of errors while consuming messages",
		}),
		topnRequests: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "search_trending_topn_requests_total",
			Help: "Total number of Top-N API requests",
		}),
		topnLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "search_trending_topn_latency_seconds",
			Help:    "Latency of Top-N API requests",
			Buckets: []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0},
		}),
		stoplistSize: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "search_trending_stoplist_size",
			Help: "Current number of words in the stop list",
		}),
	}

	r.MustRegister(m.consumedMessages, m.consumeErrors, m.topnRequests, m.topnLatency, m.stoplistSize)
	return m
}

func (m *Metrics) IncConsumedMessages() { m.consumedMessages.Inc() }
func (m *Metrics) IncConsumeErrors()    { m.consumeErrors.Inc() }
func (m *Metrics) IncTopNRequests()     { m.topnRequests.Inc() }
func (m *Metrics) SetStoplistSize(n int) { m.stoplistSize.Set(float64(n)) }

func (m *Metrics) ObserveTopNLatency(seconds float64) {
	m.topnLatency.Observe(seconds)
}
