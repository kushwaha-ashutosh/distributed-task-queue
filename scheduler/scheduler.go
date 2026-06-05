package scheduler

import (
	"context"
	"time"

	"go.uber.org/zap"

	"github.com/shali/dtq/broker"
)

// Run starts the scheduler loop that promotes due delayed jobs to ready.
// It blocks until ctx is cancelled.
func Run(ctx context.Context, b broker.Broker, interval time.Duration, log *zap.Logger) {
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n, err := b.PromoteDue(ctx)
			if err != nil && ctx.Err() == nil {
				log.Warn("promote_due error", zap.Error(err))
				continue
			}
			if n > 0 {
				log.Debug("promoted delayed jobs", zap.Int("count", n))
			}
		}
	}
}
