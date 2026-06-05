package worker_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/shali/dtq/broker"
	"github.com/shali/dtq/internal/clock"
	"github.com/shali/dtq/worker"
)

func newBroker(t *testing.T) (*broker.RedisBroker, *clock.Mock) {
	t.Helper()
	mr := miniredis.RunT(t)
	clk := &clock.Mock{T: time.Now()}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b := broker.NewRedisBroker(broker.Config{
		Redis: rdb, Clock: clk, Cap: 10000,
		VisTimeout: 5 * time.Second, BaseBack: 50 * time.Millisecond,
	})
	return b, clk
}

func enqueue(t *testing.T, b broker.Broker, n int) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < n; i++ {
		j := &broker.Job{ID: fmt.Sprintf("j%d", i), Queue: "test", Payload: []byte(`"x"`)}
		if err := b.Enqueue(ctx, j, broker.DefaultEnqueueOptions()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPool_ProcessesAllJobs(t *testing.T) {
	b, _ := newBroker(t)
	ctx := context.Background()
	const n = 20
	for i := 0; i < n; i++ {
		j := &broker.Job{ID: fmt.Sprintf("j%d", i), Queue: "test", Payload: []byte(`"x"`)}
		b.Enqueue(ctx, j, broker.DefaultEnqueueOptions())
	}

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

	runCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Run pool in background; cancel when all jobs done.
	go func() {
		for {
			time.Sleep(20 * time.Millisecond)
			if done.Load() >= n {
				cancel()
				return
			}
		}
	}()
	p.Run(runCtx)

	if got := done.Load(); got != n {
		t.Fatalf("want %d processed, got %d", n, got)
	}
}

func TestPool_FailedJobRescheduled(t *testing.T) {
	b, _ := newBroker(t)
	ctx := context.Background()
	opts := broker.DefaultEnqueueOptions()
	opts.MaxAttempts = 3
	j := &broker.Job{ID: "j1", Queue: "test", Payload: []byte(`"x"`)}
	b.Enqueue(ctx, j, opts)

	var callCount atomic.Int64
	p := worker.New(worker.Config{
		Broker:      b,
		Concurrency: 1,
		Handler: func(_ context.Context, _ *broker.Job) error {
			callCount.Add(1)
			return errors.New("boom")
		},
		PollInterval:    10 * time.Millisecond,
		MaxPollInterval: 50 * time.Millisecond,
		Logger:          zap.NewNop(),
	})

	runCtx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	p.Run(runCtx)

	// After 1 attempt the job is in delayed (backoff), count>=1
	if callCount.Load() < 1 {
		t.Fatalf("handler should have been called at least once, got %d", callCount.Load())
	}
	d, _ := b.Depths(ctx)
	// job should be in delayed (retry) or dead, not in ready/inflight
	if d["ready"] != 0 || d["inflight"] != 0 {
		t.Fatalf("want job in delayed or dead after failure, got %+v", d)
	}
}

func TestPool_GracefulShutdown(t *testing.T) {
	b, _ := newBroker(t)
	ctx := context.Background()
	// enqueue a job that takes 200ms
	j := &broker.Job{ID: "slow", Queue: "test", Payload: []byte(`"x"`)}
	b.Enqueue(ctx, j, broker.DefaultEnqueueOptions())

	var started, finished atomic.Bool
	p := worker.New(worker.Config{
		Broker:      b,
		Concurrency: 1,
		Handler: func(_ context.Context, _ *broker.Job) error {
			started.Store(true)
			time.Sleep(150 * time.Millisecond)
			finished.Store(true)
			return nil
		},
		PollInterval:    10 * time.Millisecond,
		MaxPollInterval: 50 * time.Millisecond,
		Logger:          zap.NewNop(),
	})

	runCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	// cancel shortly after the job starts
	go func() {
		for !started.Load() {
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	p.Run(runCtx)

	// Pool.Run should not return until in-flight workers finish.
	if !finished.Load() {
		t.Fatal("in-flight job should finish before Run returns")
	}
}
