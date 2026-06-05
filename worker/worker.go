package worker

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/shali/dtq/broker"
)

// Handler processes a single job. Return a non-nil error to trigger retry.
type Handler func(ctx context.Context, job *broker.Job) error

// Config holds worker pool configuration.
type Config struct {
	Broker          broker.Broker
	Handler         Handler
	Concurrency     int           // number of worker goroutines
	PrefetchBuffer  int           // bounded channel size
	PollInterval    time.Duration // poll when queue is empty
	MaxPollInterval time.Duration // max poll backoff
	VisTimeout      int64         // visibility timeout in ms (0 = broker default)
	Logger          *zap.Logger
}

func (c *Config) setDefaults() {
	if c.Concurrency <= 0 {
		c.Concurrency = 10
	}
	if c.PrefetchBuffer <= 0 {
		c.PrefetchBuffer = c.Concurrency * 2
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 50 * time.Millisecond
	}
	if c.MaxPollInterval <= 0 {
		c.MaxPollInterval = 2 * time.Second
	}
	if c.Logger == nil {
		c.Logger, _ = zap.NewProduction()
	}
}

// Pool is a worker pool. Start it with Run; stop with the context.
type Pool struct {
	cfg Config
	wg  sync.WaitGroup
}

func New(cfg Config) *Pool {
	cfg.setDefaults()
	return &Pool{cfg: cfg}
}

// Run blocks until ctx is done, then drains in-flight workers.
// It starts one fetcher goroutine and cfg.Concurrency worker goroutines.
func (p *Pool) Run(ctx context.Context) {
	jobs := make(chan *broker.Job, p.cfg.PrefetchBuffer)

	// Start workers first so the channel is consumed.
	for i := 0; i < p.cfg.Concurrency; i++ {
		p.wg.Add(1)
		go p.workerLoop(jobs)
	}

	// Fetcher runs until ctx is cancelled, then closes the channel.
	p.fetchLoop(ctx, jobs)

	// Context is done — close channel so workers drain and exit.
	close(jobs)
	p.wg.Wait()
}

func (p *Pool) fetchLoop(ctx context.Context, jobs chan<- *broker.Job) {
	interval := p.cfg.PollInterval
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		job, err := p.cfg.Broker.Claim(ctx, p.cfg.VisTimeout)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			p.cfg.Logger.Warn("claim error, backing off", zap.Error(err), zap.Duration("backoff", interval))
			select {
			case <-ctx.Done():
				return
			case <-time.After(interval):
			}
			interval = min(interval*2, p.cfg.MaxPollInterval)
			continue
		}

		if job == nil {
			// Nothing to do — poll backoff.
			select {
			case <-ctx.Done():
				return
			case <-time.After(interval):
			}
			interval = min(interval*2, p.cfg.MaxPollInterval)
			continue
		}

		// Got a job — reset backoff and send it (blocks when buffer full).
		interval = p.cfg.PollInterval
		select {
		case <-ctx.Done():
			// Put it back by nacking immediately.
			_ = p.cfg.Broker.Reschedule(context.Background(), job.ID, "shutdown")
			return
		case jobs <- job:
		}
	}
}

func (p *Pool) workerLoop(jobs <-chan *broker.Job) {
	defer p.wg.Done()
	for job := range jobs {
		p.process(job)
	}
}

func (p *Pool) process(job *broker.Job) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	err := p.cfg.Handler(ctx, job)
	if err == nil {
		if ackErr := p.cfg.Broker.Ack(ctx, job.ID); ackErr != nil {
			p.cfg.Logger.Error("ack failed", zap.String("job", job.ID), zap.Error(ackErr))
		}
		return
	}

	p.cfg.Logger.Warn("job failed, rescheduling",
		zap.String("job", job.ID),
		zap.Int("attempts", job.Attempts),
		zap.Error(err))

	if rsErr := p.cfg.Broker.Reschedule(ctx, job.ID, err.Error()); rsErr != nil {
		p.cfg.Logger.Error("reschedule failed", zap.String("job", job.ID), zap.Error(rsErr))
	}
}

func min(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
