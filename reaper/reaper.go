package reaper

import (
	"context"
	"time"

	"go.uber.org/zap"

	"github.com/shali/dtq/broker"
)

// Run starts the reaper loop that requeues or DLQs expired-lease inflight jobs.
// It blocks until ctx is cancelled.
func Run(ctx context.Context, b broker.Broker, interval time.Duration, log *zap.Logger) {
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
			n, err := b.ReapExpired(ctx)
			if err != nil && ctx.Err() == nil {
				log.Warn("reap_expired error", zap.Error(err))
				continue
			}
			if n > 0 {
				log.Info("reaped expired leases", zap.Int("count", n))
			}
		}
	}
}
