package consumer

import (
	"encoding/json"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/wildberries/search-trending/internal/metrics"
	"github.com/wildberries/search-trending/internal/topn"
)

type SearchEvent struct {
	Query     string `json:"query"`
	Timestamp int64  `json:"timestamp"`
	UserID    string `json:"user_id"`
	Platform  string `json:"platform,omitempty"`
}

type Consumer struct {
	conn    *nats.Conn
	sub     *nats.Subscription
	subject string
	engine  *topn.Engine
	metrics *metrics.Metrics
	logger  *slog.Logger
}

func New(natsURL, subject string, engine *topn.Engine, met *metrics.Metrics, logger *slog.Logger) (*Consumer, error) {
	opts := []nats.Option{
		nats.Name("search-trending-consumer"),
		nats.ReconnectWait(2 * time.Second),
		nats.MaxReconnects(-1),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			logger.Warn("NATS disconnected", "error", err)
		}),
		nats.ReconnectHandler(func(_ *nats.Conn) {
			logger.Info("NATS reconnected")
		}),
	}

	conn, err := nats.Connect(natsURL, opts...)
	if err != nil {
		return nil, err
	}

	return &Consumer{
		conn:    conn,
		subject: subject,
		engine:  engine,
		metrics: met,
		logger:  logger,
	}, nil
}

func (c *Consumer) Start() error {
	sub, err := c.conn.Subscribe(c.subject, c.handleMessage)
	if err != nil {
		return err
	}
	c.sub = sub
	c.logger.Info("Subscribed to NATS subject", "subject", c.subject)
	return nil
}

func (c *Consumer) Stop() {
	if c.conn != nil {
		if err := c.conn.Drain(); err != nil {
			c.logger.Warn("NATS drain error", "error", err)
		}
	}
}

func (c *Consumer) IsConnected() bool {
	return c.conn != nil && c.conn.IsConnected()
}

func (c *Consumer) handleMessage(msg *nats.Msg) {
	var event SearchEvent
	if err := json.Unmarshal(msg.Data, &event); err != nil {
		c.metrics.IncConsumeErrors()
		return
	}

	if event.Query == "" {
		c.metrics.IncConsumeErrors()
		return
	}

	var ts time.Time
	if event.Timestamp > 0 {
		ts = time.UnixMilli(event.Timestamp)
	} else {
		ts = time.Now()
	}

	c.engine.Record(event.Query, ts)
	c.metrics.IncConsumedMessages()
}
