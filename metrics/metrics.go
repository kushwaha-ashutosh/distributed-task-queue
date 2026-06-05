package metrics

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"github.com/shali/dtq/broker"
)

var (
	JobsEnqueued = promauto.NewCounter(prometheus.CounterOpts{
		Name: "dtq_jobs_enqueued_total",
		Help: "Total jobs accepted into the queue.",
	})
	JobsCompleted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "dtq_jobs_completed_total",
		Help: "Total jobs successfully completed.",
	})
	JobsFailed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "dtq_jobs_failed_total",
		Help: "Total job execution failures (retried or dead).",
	})
	JobsRetried = promauto.NewCounter(prometheus.CounterOpts{
		Name: "dtq_jobs_retried_total",
		Help: "Total jobs moved back to retry queue.",
	})
	JobsDead = promauto.NewCounter(prometheus.CounterOpts{
		Name: "dtq_jobs_dead_total",
		Help: "Total jobs moved to dead-letter queue.",
	})

	ExecutionLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "dtq_job_execution_seconds",
		Help:    "Job handler execution time.",
		Buckets: prometheus.DefBuckets,
	})
	DispatchLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "dtq_job_dispatch_seconds",
		Help:    "Time from enqueue to first claim.",
		Buckets: prometheus.DefBuckets,
	})

	QueueDepthReady    = promauto.NewGauge(prometheus.GaugeOpts{Name: "dtq_queue_depth_ready", Help: "Jobs in ready state."})
	QueueDepthDelayed  = promauto.NewGauge(prometheus.GaugeOpts{Name: "dtq_queue_depth_delayed", Help: "Jobs in delayed state."})
	QueueDepthInflight = promauto.NewGauge(prometheus.GaugeOpts{Name: "dtq_queue_depth_inflight", Help: "Jobs currently inflight."})
	QueueDepthDead     = promauto.NewGauge(prometheus.GaugeOpts{Name: "dtq_queue_depth_dead", Help: "Jobs in dead-letter queue."})

	GoroutineCount = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "dtq_goroutines",
		Help: "Current goroutine count (leak detector).",
	})
)

// Handler returns the Prometheus HTTP handler.
func Handler() http.Handler { return promhttp.Handler() }

// CollectDepths scrapes broker depths into gauges on a ticker.
func CollectDepths(ctx context.Context, b broker.Broker, interval time.Duration, log *zap.Logger) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			depths, err := b.Depths(ctx)
			if err != nil {
				log.Warn("metrics depth collect", zap.Error(err))
				continue
			}
			QueueDepthReady.Set(float64(depths["ready"]))
			QueueDepthDelayed.Set(float64(depths["delayed"]))
			QueueDepthInflight.Set(float64(depths["inflight"]))
			QueueDepthDead.Set(float64(depths["dead"]))
		}
	}
}
