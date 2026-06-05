package broker_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/shali/dtq/broker"
	"github.com/shali/dtq/internal/clock"
)

func newTestBroker(t *testing.T) (*broker.RedisBroker, *miniredis.Miniredis, *clock.Mock) {
	t.Helper()
	mr := miniredis.RunT(t)
	clk := &clock.Mock{T: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b := broker.NewRedisBroker(broker.Config{
		Redis:      rdb,
		Clock:      clk,
		Cap:        1000,
		VisTimeout: 30 * time.Second,
		BaseBack:   100 * time.Millisecond,
	})
	return b, mr, clk
}

func makeJob(id string) *broker.Job {
	return &broker.Job{
		ID:      id,
		Queue:   "default",
		Payload: []byte(`"hello"`),
	}
}

// --- Enqueue ---

func TestEnqueue_Happy(t *testing.T) {
	b, _, _ := newTestBroker(t)
	ctx := context.Background()
	err := b.Enqueue(ctx, makeJob("j1"), broker.DefaultEnqueueOptions())
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	depths, err := b.Depths(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if depths["ready"] != 1 {
		t.Fatalf("want ready=1 got %d", depths["ready"])
	}
}

func TestEnqueue_QueueFull(t *testing.T) {
	// cap is 1000 in the config above — set a tiny cap by rebuilding
	mr := miniredis.RunT(t)
	clk := &clock.Mock{T: time.Now()}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b2 := broker.NewRedisBroker(broker.Config{
		Redis: rdb, Clock: clk, Cap: 1,
		VisTimeout: 30 * time.Second, BaseBack: 100 * time.Millisecond,
	})
	ctx := context.Background()
	if err := b2.Enqueue(ctx, makeJob("j1"), broker.DefaultEnqueueOptions()); err != nil {
		t.Fatal(err)
	}
	if err := b2.Enqueue(ctx, makeJob("j2"), broker.DefaultEnqueueOptions()); err != broker.ErrQueueFull {
		t.Fatalf("want ErrQueueFull got %v", err)
	}
}

func TestEnqueue_Delayed(t *testing.T) {
	b, _, _ := newTestBroker(t)
	ctx := context.Background()
	opts := broker.DefaultEnqueueOptions()
	opts.Delay = 5 * time.Second
	if err := b.Enqueue(ctx, makeJob("j1"), opts); err != nil {
		t.Fatal(err)
	}
	d, _ := b.Depths(ctx)
	if d["ready"] != 0 || d["delayed"] != 1 {
		t.Fatalf("want delayed=1 got ready=%d delayed=%d", d["ready"], d["delayed"])
	}
}

// --- Claim ---

func TestClaim_Happy(t *testing.T) {
	b, _, _ := newTestBroker(t)
	ctx := context.Background()
	b.Enqueue(ctx, makeJob("j1"), broker.DefaultEnqueueOptions())
	job, err := b.Claim(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if job == nil {
		t.Fatal("expected job, got nil")
	}
	if job.ID != "j1" {
		t.Fatalf("want j1 got %s", job.ID)
	}
	if job.Attempts != 1 {
		t.Fatalf("attempts should be 1 at claim, got %d", job.Attempts)
	}
	d, _ := b.Depths(ctx)
	if d["ready"] != 0 || d["inflight"] != 1 {
		t.Fatalf("want inflight=1, got %+v", d)
	}
}

func TestClaim_EmptyQueue(t *testing.T) {
	b, _, _ := newTestBroker(t)
	job, err := b.Claim(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if job != nil {
		t.Fatalf("expected nil, got %+v", job)
	}
}

func TestClaim_PriorityOrder(t *testing.T) {
	b, _, _ := newTestBroker(t)
	ctx := context.Background()
	low := broker.DefaultEnqueueOptions()
	low.Priority = broker.PriorityLow
	high := broker.DefaultEnqueueOptions()
	high.Priority = broker.PriorityHigh

	b.Enqueue(ctx, makeJob("low"), low)
	b.Enqueue(ctx, makeJob("high"), high)

	job, _ := b.Claim(ctx, 0)
	if job.ID != "high" {
		t.Fatalf("want high-priority first, got %s", job.ID)
	}
}

// --- Ack ---

func TestAck(t *testing.T) {
	b, _, _ := newTestBroker(t)
	ctx := context.Background()
	b.Enqueue(ctx, makeJob("j1"), broker.DefaultEnqueueOptions())
	b.Claim(ctx, 0)
	if err := b.Ack(ctx, "j1"); err != nil {
		t.Fatal(err)
	}
	d, _ := b.Depths(ctx)
	if d["inflight"] != 0 {
		t.Fatalf("want inflight=0 after ack, got %d", d["inflight"])
	}
	if _, err := b.GetJob(ctx, "j1"); err != broker.ErrNotFound {
		t.Fatalf("want ErrNotFound after ack, got %v", err)
	}
}

// --- Reschedule (retry) ---

func TestReschedule_Retry(t *testing.T) {
	b, _, _ := newTestBroker(t)
	ctx := context.Background()
	opts := broker.DefaultEnqueueOptions()
	opts.MaxAttempts = 3
	b.Enqueue(ctx, makeJob("j1"), opts)
	b.Claim(ctx, 0)
	if err := b.Reschedule(ctx, "j1", "some error"); err != nil {
		t.Fatal(err)
	}
	d, _ := b.Depths(ctx)
	// attempts=1 < maxAttempts=3 → should go to delayed
	if d["delayed"] != 1 {
		t.Fatalf("want delayed=1 after retry, got %+v", d)
	}
}

func TestReschedule_ToDead(t *testing.T) {
	b, _, _ := newTestBroker(t)
	ctx := context.Background()
	opts := broker.DefaultEnqueueOptions()
	opts.MaxAttempts = 1
	b.Enqueue(ctx, makeJob("j1"), opts)
	b.Claim(ctx, 0) // attempts becomes 1
	if err := b.Reschedule(ctx, "j1", "fatal"); err != nil {
		t.Fatal(err)
	}
	d, _ := b.Depths(ctx)
	if d["dead"] != 1 {
		t.Fatalf("want dead=1, got %+v", d)
	}
}

// --- PromoteDue ---

func TestPromoteDue(t *testing.T) {
	b, _, clk := newTestBroker(t)
	ctx := context.Background()
	opts := broker.DefaultEnqueueOptions()
	opts.Delay = 10 * time.Second
	b.Enqueue(ctx, makeJob("j1"), opts)

	d, _ := b.Depths(ctx)
	if d["delayed"] != 1 {
		t.Fatal("expected in delayed")
	}

	// advance clock past due time
	clk.Advance(15 * time.Second)
	n, err := b.PromoteDue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("want promoted=1, got %d", n)
	}
	d, _ = b.Depths(ctx)
	if d["ready"] != 1 {
		t.Fatalf("want ready=1 after promote, got %+v", d)
	}
}

// --- ReapExpired ---

func TestReapExpired_Requeue(t *testing.T) {
	b, _, clk := newTestBroker(t)
	ctx := context.Background()
	opts := broker.DefaultEnqueueOptions()
	opts.MaxAttempts = 3

	b.Enqueue(ctx, makeJob("j1"), opts)
	b.Claim(ctx, 0) // leased for 30s, attempts=1

	// advance clock past lease deadline
	clk.Advance(35 * time.Second)
	n, err := b.ReapExpired(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("want reaped=1, got %d", n)
	}
	d, _ := b.Depths(ctx)
	// attempts=1 < maxAttempts=3 → back to ready (reap doesn't go through delay)
	if d["ready"] != 1 {
		t.Fatalf("want ready=1 after reap, got %+v", d)
	}
}

func TestReapExpired_ToDead(t *testing.T) {
	b, _, clk := newTestBroker(t)
	ctx := context.Background()
	opts := broker.DefaultEnqueueOptions()
	opts.MaxAttempts = 1

	b.Enqueue(ctx, makeJob("j1"), opts)
	b.Claim(ctx, 0) // attempts=1

	clk.Advance(35 * time.Second)
	b.ReapExpired(ctx)
	d, _ := b.Depths(ctx)
	if d["dead"] != 1 {
		t.Fatalf("want dead=1 after reap-to-dead, got %+v", d)
	}
}

// --- Cancel ---

func TestCancel(t *testing.T) {
	b, _, _ := newTestBroker(t)
	ctx := context.Background()
	b.Enqueue(ctx, makeJob("j1"), broker.DefaultEnqueueOptions())
	if err := b.Cancel(ctx, "j1"); err != nil {
		t.Fatal(err)
	}
	d, _ := b.Depths(ctx)
	if d["ready"] != 0 {
		t.Fatalf("want ready=0 after cancel, got %d", d["ready"])
	}
}

// --- RequeueFromDead ---

func TestRequeueFromDead(t *testing.T) {
	b, _, _ := newTestBroker(t)
	ctx := context.Background()
	opts := broker.DefaultEnqueueOptions()
	opts.MaxAttempts = 1
	b.Enqueue(ctx, makeJob("j1"), opts)
	b.Claim(ctx, 0)
	b.Reschedule(ctx, "j1", "err")

	d, _ := b.Depths(ctx)
	if d["dead"] != 1 {
		t.Fatal("precondition: want dead=1")
	}
	n, err := b.RequeueFromDead(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("want moved=1, got %d", n)
	}
	d, _ = b.Depths(ctx)
	if d["ready"] != 1 {
		t.Fatalf("want ready=1 after requeue, got %+v", d)
	}
}
