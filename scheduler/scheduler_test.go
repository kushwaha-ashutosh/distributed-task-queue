package scheduler_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/shali/dtq/broker"
	"github.com/shali/dtq/internal/clock"
	"github.com/shali/dtq/scheduler"
)

func TestScheduler_PromotesDueJobs(t *testing.T) {
	mr := miniredis.RunT(t)
	clk := &clock.Mock{T: time.Now()}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b := broker.NewRedisBroker(broker.Config{
		Redis: rdb, Clock: clk, Cap: 1000,
		VisTimeout: 30 * time.Second, BaseBack: 50 * time.Millisecond,
	})
	ctx := context.Background()

	// Enqueue 3 delayed jobs
	for i := 0; i < 3; i++ {
		opts := broker.DefaultEnqueueOptions()
		opts.Delay = 2 * time.Second
		j := &broker.Job{ID: fmt.Sprintf("j%d", i), Queue: "test", Payload: []byte(`"x"`)}
		b.Enqueue(ctx, j, opts)
	}

	d, _ := b.Depths(ctx)
	if d["delayed"] != 3 {
		t.Fatalf("want delayed=3, got %+v", d)
	}

	// Advance clock past due time
	clk.Advance(3 * time.Second)

	// Run scheduler once (single tick via short interval)
	sctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	scheduler.Run(sctx, b, 50*time.Millisecond, zap.NewNop())

	d, _ = b.Depths(ctx)
	if d["ready"] != 3 {
		t.Fatalf("want ready=3 after promote, got %+v", d)
	}
}
