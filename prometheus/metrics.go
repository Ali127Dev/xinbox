// Package prometheus exports xinbox metrics to Prometheus: processing counters
// and latency histograms fed by hooks, backlog gauges read from the store on
// every scrape, and idempotency-key counters.
//
//	m, err := xprom.NewMetrics(prometheus.DefaultRegisterer)
//	worker := xinbox.NewWorker(store, handler, xinbox.WithHooks(m.Hooks()))
//	enqueuer := xinbox.NewEnqueuer(store, db, xinbox.WithHooks(m.Hooks()))
//	keeper := idempotency.New(keys, idempotency.WithHooks(m.IdempotencyHooks()))
//	prometheus.MustRegister(xprom.NewStatsCollector(store))
//
// Exported series (namespace "xinbox" by default):
//
//	xinbox_messages_processed_total{topic}
//	xinbox_messages_failed_total{topic,dead}
//	xinbox_messages_duplicate_total{topic}        redeliveries skipped by a Processor
//	xinbox_messages_received_total{result}        stored / duplicate, from an Enqueuer
//	xinbox_processing_duration_seconds{topic}     handler + commit
//	xinbox_processing_lag_seconds{topic}          first received -> processed
//	xinbox_batch_duration_seconds                 one claim/process cycle
//	xinbox_batch_messages{result}                 claimed / processed / failed / released / lease_lost per batch
//	xinbox_store_errors_total{op}
//	xinbox_idempotency_requests_total{result}     executed / replayed / in_progress / mismatch
//	xinbox_backlog_messages{status}               pending / processing / dead (collector)
//	xinbox_backlog_oldest_due_seconds             lag of the oldest due message (collector)
//	xinbox_stats_errors_total                     failed Stats scrapes (collector)
package prometheus

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/idempotency"
	prom "github.com/prometheus/client_golang/prometheus"
)

// Option configures NewMetrics and NewStatsCollector.
type Option func(*config)

type config struct {
	namespace      string
	constLabels    prom.Labels
	topicLabel     bool
	lagBuckets     []float64
	durationBucket []float64
	scrapeTimeout  time.Duration
}

func newConfig(opts []Option) config {
	c := config{
		namespace:      "xinbox",
		topicLabel:     true,
		lagBuckets:     []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600},
		durationBucket: prom.DefBuckets,
		scrapeTimeout:  5 * time.Second,
	}
	for _, o := range opts {
		o(&c)
	}
	return c
}

// WithNamespace sets the metric name prefix (default "xinbox").
func WithNamespace(ns string) Option { return func(c *config) { c.namespace = ns } }

// WithConstLabels adds constant labels to every series, e.g. {"inbox": "payments"}
// when one process runs several inboxes.
func WithConstLabels(l prom.Labels) Option { return func(c *config) { c.constLabels = l } }

// WithoutTopicLabel drops the per-topic label, for deployments with unbounded
// or very many topics (label cardinality).
func WithoutTopicLabel() Option { return func(c *config) { c.topicLabel = false } }

// WithLagBuckets overrides the processing-lag histogram buckets (seconds).
func WithLagBuckets(b []float64) Option { return func(c *config) { c.lagBuckets = b } }

// WithDurationBuckets overrides the processing and batch duration buckets (seconds).
func WithDurationBuckets(b []float64) Option { return func(c *config) { c.durationBucket = b } }

// WithScrapeTimeout bounds the Stats query run on each scrape (default 5s).
func WithScrapeTimeout(d time.Duration) Option { return func(c *config) { c.scrapeTimeout = d } }

var resultLabel = []string{"result"}

// Metrics holds the hook-fed metrics. Create it once per registry.
type Metrics struct {
	cfg         config
	processed   *prom.CounterVec
	failed      *prom.CounterVec
	duplicate   *prom.CounterVec
	received    *prom.CounterVec
	duration    *prom.HistogramVec
	lag         *prom.HistogramVec
	batch       prom.Histogram
	batchMsgs   *prom.HistogramVec
	storeErrors *prom.CounterVec
	idem        *prom.CounterVec
}

// NewMetrics creates the metrics and registers them with reg (nil skips
// registration, e.g. to register them yourself).
func NewMetrics(reg prom.Registerer, opts ...Option) (*Metrics, error) {
	c := newConfig(opts)
	topic := []string{"topic"}
	if !c.topicLabel {
		topic = nil
	}
	counter := func(name, help string, labels []string) *prom.CounterVec {
		return prom.NewCounterVec(prom.CounterOpts{Namespace: c.namespace, ConstLabels: c.constLabels, Name: name, Help: help}, labels)
	}
	histogram := func(name, help string, buckets []float64, labels []string) *prom.HistogramVec {
		return prom.NewHistogramVec(prom.HistogramOpts{Namespace: c.namespace, ConstLabels: c.constLabels,
			Name: name, Help: help, Buckets: buckets}, labels)
	}
	m := &Metrics{
		cfg:       c,
		processed: counter("messages_processed_total", "Messages whose handler succeeded and whose transaction committed.", topic),
		failed: counter("messages_failed_total", "Failed processing attempts; dead=true when the message was dead-lettered.",
			append(append([]string{}, topic...), "dead")),
		duplicate: counter("messages_duplicate_total", "Redelivered messages skipped because they were already processed.", topic),
		received:  counter("messages_received_total", "Messages stored by an Enqueuer, by result (stored or duplicate).", resultLabel),
		duration:  histogram("processing_duration_seconds", "Time spent in the handler and its commit.", c.durationBucket, topic),
		lag:       histogram("processing_lag_seconds", "Time from first receipt to successful processing.", c.lagBuckets, topic),
		batch: prom.NewHistogram(prom.HistogramOpts{Namespace: c.namespace, ConstLabels: c.constLabels,
			Name: "batch_duration_seconds", Help: "Duration of one claim/process cycle.", Buckets: c.durationBucket}),
		batchMsgs:   histogram("batch_messages", "Messages per batch by result.", prom.ExponentialBuckets(1, 2, 12), resultLabel),
		storeErrors: counter("store_errors_total", "Failed store operations by operation.", []string{"op"}),
		idem:        counter("idempotency_requests_total", "Idempotency-key requests by result.", resultLabel),
	}
	if reg != nil {
		for _, col := range m.Collectors() {
			if err := reg.Register(col); err != nil {
				return nil, err
			}
		}
	}
	return m, nil
}

// Collectors returns every collector, for manual registration.
func (m *Metrics) Collectors() []prom.Collector {
	return []prom.Collector{m.processed, m.failed, m.duplicate, m.received, m.duration, m.lag, m.batch,
		m.batchMsgs, m.storeErrors, m.idem}
}

func (m *Metrics) topic(msg xinbox.Message) []string {
	if !m.cfg.topicLabel {
		return nil
	}
	return []string{msg.Topic}
}

// Hooks returns xinbox hooks that feed the metrics. Pass them to workers,
// processors and enqueuers with xinbox.WithHooks; they combine with any other
// hooks you install.
func (m *Metrics) Hooks() xinbox.Hooks {
	return xinbox.Hooks{
		OnProcessed: func(msg xinbox.Message, d time.Duration) {
			m.processed.WithLabelValues(m.topic(msg)...).Inc()
			m.duration.WithLabelValues(m.topic(msg)...).Observe(d.Seconds())
			if !msg.ReceivedAt.IsZero() {
				m.lag.WithLabelValues(m.topic(msg)...).Observe(max(time.Since(msg.ReceivedAt).Seconds(), 0))
			}
		},
		OnFailed: func(msg xinbox.Message, _ error, dead bool) {
			m.failed.WithLabelValues(append(m.topic(msg), strconv.FormatBool(dead))...).Inc()
		},
		OnDuplicate: func(msg xinbox.Message) { m.duplicate.WithLabelValues(m.topic(msg)...).Inc() },
		OnReceived: func(stored, duplicates int) {
			m.received.WithLabelValues("stored").Add(float64(stored))
			m.received.WithLabelValues("duplicate").Add(float64(duplicates))
		},
		OnStoreError: func(op string, _ error) { m.storeErrors.WithLabelValues(op).Inc() },
		OnBatch: func(r xinbox.BatchResult) {
			m.batch.Observe(r.Duration.Seconds())
			m.batchMsgs.WithLabelValues("claimed").Observe(float64(r.Claimed))
			m.batchMsgs.WithLabelValues("processed").Observe(float64(r.Processed))
			m.batchMsgs.WithLabelValues("failed").Observe(float64(r.Failed))
			m.batchMsgs.WithLabelValues("released").Observe(float64(r.Released))
			m.batchMsgs.WithLabelValues("lease_lost").Observe(float64(r.LeaseLost))
		},
	}
}

// IdempotencyHooks returns idempotency.Keeper hooks that feed the metrics.
func (m *Metrics) IdempotencyHooks() idempotency.Hooks {
	return idempotency.Hooks{
		OnExecuted: func(string) { m.idem.WithLabelValues("executed").Inc() },
		OnReplayed: func(string) { m.idem.WithLabelValues("replayed").Inc() },
		OnRejected: func(_ string, err error) {
			result := "in_progress"
			if errors.Is(err, idempotency.ErrMismatch) {
				result = "mismatch"
			}
			m.idem.WithLabelValues(result).Inc()
		},
		OnStoreError: func(op string, _ error) { m.storeErrors.WithLabelValues("idempotency_" + op).Inc() },
	}
}

// StatsSource is implemented by every built-in store.
type StatsSource interface {
	Stats(ctx context.Context) (xinbox.Stats, error)
}

type statsCollector struct {
	src         StatsSource
	timeout     time.Duration
	backlog     *prom.Desc
	oldest      *prom.Desc
	statsErrors prom.Counter
}

// NewStatsCollector returns a collector that queries src.Stats on every scrape
// and exports the backlog gauges. Register it once per inbox table — not once
// per worker — since every worker sees the same table.
func NewStatsCollector(src StatsSource, opts ...Option) prom.Collector {
	c := newConfig(opts)
	return &statsCollector{
		src:     src,
		timeout: c.scrapeTimeout,
		backlog: prom.NewDesc(prom.BuildFQName(c.namespace, "backlog", "messages"),
			"Messages in the inbox by status (processed messages are not counted).", []string{"status"}, c.constLabels),
		oldest: prom.NewDesc(prom.BuildFQName(c.namespace, "backlog", "oldest_due_seconds"),
			"How long the oldest due pending message has been waiting.", nil, c.constLabels),
		statsErrors: prom.NewCounter(prom.CounterOpts{Namespace: c.namespace, ConstLabels: c.constLabels,
			Name: "stats_errors_total", Help: "Failed backlog Stats queries during scrapes."}),
	}
}

func (s *statsCollector) Describe(ch chan<- *prom.Desc) {
	ch <- s.backlog
	ch <- s.oldest
	s.statsErrors.Describe(ch)
}

func (s *statsCollector) Collect(ch chan<- prom.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	st, err := s.src.Stats(ctx)
	if err != nil {
		s.statsErrors.Inc()
		s.statsErrors.Collect(ch)
		return
	}
	ch <- prom.MustNewConstMetric(s.backlog, prom.GaugeValue, float64(st.Pending), string(xinbox.StatusPending))
	ch <- prom.MustNewConstMetric(s.backlog, prom.GaugeValue, float64(st.Processing), string(xinbox.StatusProcessing))
	ch <- prom.MustNewConstMetric(s.backlog, prom.GaugeValue, float64(st.Dead), string(xinbox.StatusDead))
	ch <- prom.MustNewConstMetric(s.oldest, prom.GaugeValue, st.OldestPending.Seconds())
	s.statsErrors.Collect(ch)
}
