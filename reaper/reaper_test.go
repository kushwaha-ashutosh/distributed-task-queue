package reaper_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/shali/dtq/broker"
	"github.com/shali/dtq/internal/clock"
	"github.com/shali/dtq/reaper"
	"github.com/shali/dtq/worker"
)

// TestReaper_AtLeastOnce — enqueue N jobs, kill workers mid-execution (simulate crash
// by abandoning leases without acking), advance clock past lease, then verify
// all jobs eventually complete.
func TestReaper_AtLeastOnce(t *testing.T) {
	mr := miniredis.RunT(t)
	clk := &clock.Mock{T: time.Now()}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b := broker.NewRedisBroker(broker.Config{
		Redis: rdb, Clock: clk, Cap: 1000,
		VisTimeout: 5 * time.Second,
		BaseBack:   10 * time.Millisecond,
	})
	ctx := context.Background()

	const n = 5
	for i := 0; i < n; i++ {
		j := &broker.Job{ID: fmt.Sprintf("j%d", i), Queue: "test", Payload: []byte(`"x"`)}
		opts := broker.DefaultEnqueueOptions()
		opts.MaxAttempts = 5
		b.Enqueue(ctx, j, opts)
	}

	// "Crash" workers: claim all jobs but never ack them.
	for i := 0; i < n; i++ {
		job, _ := b.Claim(ctx, 0)
		_ = job // deliberately dropped (simulates crash)
	}

	d, _ := b.Depths(ctx)
	if d["inflight"] != n {
		t.Fatalf("want %d inflight, got %+v", n, d)
	}

	// Advance clock past lease deadline
	clk.Advance(10 * time.Second)

	// Run reaper once
	rctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	reaper.Run(rctx, b, 50*time.Millisecond, zap.NewNop())

	d, _ = b.Depths(ctx)
	if d["inflight"] != 0 {
		t.Fatalf("want inflight=0 after reap, got %+v", d)
	}
	if d["ready"] != int64(n) {
		t.Fatalf("want ready=%d after reap, got %+v", n, d)
	}
}

// TestReaper_BoundedDeliveries — crashed jobs are DLQ'd after maxAttempts, not delivered forever.
func TestReaper_BoundedDeliveries(t *testing.T) {
	mr := miniredis.RunT(t)
	clk := &clock.Mock{T: time.Now()}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b := broker.NewRedisBroker(broker.Config{
		Redis: rdb, Clock: clk, Cap: 1000,
		VisTimeout: 1 * time.Second,
		BaseBack:   10 * time.Millisecond,
	})
	ctx := context.Background()

	opts := broker.DefaultEnqueueOptions()
	opts.MaxAttempts = 2
	j := &broker.Job{ID: "poison", Queue: "test", Payload: []byte(`"x"`)}
	b.Enqueue(ctx, j, opts)

	// Simulate 2 claim+crash cycles
	for attempt := 0; attempt < 2; attempt++ {
		job, err := b.Claim(ctx, 0)
		if err != nil || job == nil {
			t.Fatalf("claim %d: err=%v job=%v", attempt, err, job)
		}
		clk.Advance(2 * time.Second)

		rctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		reaper.Run(rctx, b, 50*time.Millisecond, zap.NewNop())
		cancel()
	}

	d, _ := b.Depths(ctx)
	if d["dead"] != 1 {
		t.Fatalf("want dead=1 after maxAttempts exhausted by crashes, got %+v", d)
	}
}

// TestChaos_WorkerDeathThenRecovery — full end-to-end: enqueue, let workers crash, reap, process.
func TestChaos_WorkerDeathThenRecovery(t *testing.T) {
	mr := miniredis.RunT(t)
	clk := &clock.Mock{T: time.Now()}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b := broker.NewRedisBroker(broker.Config{
		Redis: rdb, Clock: clk, Cap: 1000,
		VisTimeout: 2 * time.Second,
		BaseBack:   10 * time.Millisecond,
	})
	ctx := context.Background()

	const n = 10
	for i := 0; i < n; i++ {
		j := &broker.Job{ID: fmt.Sprintf("j%d", i), Queue: "test", Payload: []byte(`"x"`)}
		opts := broker.DefaultEnqueueOptions()
		opts.MaxAttempts = 5
		b.Enqueue(ctx, j, opts)
	}

	// Claim all without acking (simulate crash)
	for i := 0; i < n; i++ {
		b.Claim(ctx, 0)
	}

	// Advance clock and reap
	clk.Advance(5 * time.Second)
	rctx, rcancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	reaper.Run(rctx, b, 50*time.Millisecond, zap.NewNop())
	rcancel()

	// Now run a healthy worker pool to completion
	var done atomic.Int64
	p := worker.New(worker.Config{
		Broker:      b,
		Concurrency: 5,
		Handler: func(_ context.Context, _ *broker.Job) error {
			done.Add(1)
			return nil
		},
		PollInterval:    10 * time.Millisecond,
		MaxPollInterval: 100 * time.Millisecond,
		Logger:          zap.NewNop(),
	})

	pctx, pcancel := context.WithTimeout(context.Background(), 5*time.Second)
	go func() {
		for done.Load() < n {
			time.Sleep(10 * time.Millisecond)
		}
		pcancel()
	}()
	p.Run(pctx)

	if done.Load() < int64(n) {
		t.Fatalf("want %d processed (at-least-once), got %d", n, done.Load())
	}
}
