package broker

import "context"

// Broker is the only interface CLI, metrics, and workers talk to.
// All state transitions go through this; no component touches raw Redis.
type Broker interface {
	// Enqueue submits a job. Returns ErrQueueFull if over cap.
	Enqueue(ctx context.Context, job *Job, opts EnqueueOptions) error

	// Claim atomically pops the highest-priority ready job and leases it.
	// Returns nil, nil when the queue is empty.
	Claim(ctx context.Context, visibilityTimeout int64) (*Job, error)

	// Ack marks a job completed and removes it.
	Ack(ctx context.Context, jobID string) error

	// Reschedule nacks a job: retry with backoff or move to DLQ.
	Reschedule(ctx context.Context, jobID string, errMsg string) error

	// GetJob returns the current state of a job.
	GetJob(ctx context.Context, jobID string) (*Job, error)

	// Cancel removes a ready or delayed job (no-op if inflight/done).
	Cancel(ctx context.Context, jobID string) error

	// --- Scheduler / Reaper (called by control goroutines) ---

	// PromoteDue moves delayed jobs whose due time has passed to ready.
	PromoteDue(ctx context.Context) (int, error)

	// ReapExpired requeues or DLQs inflight jobs whose lease has expired.
	ReapExpired(ctx context.Context) (int, error)

	// --- Introspection (CLI + metrics) ---

	// Depths returns queue depths by state.
	Depths(ctx context.Context) (map[string]int64, error)

	// PeekDead returns up to n job IDs from the dead-letter queue.
	PeekDead(ctx context.Context, n int64) ([]string, error)

	// RequeueFromDead moves up to n dead jobs back to ready.
	RequeueFromDead(ctx context.Context, n int64) (int64, error)

	// Purge deletes all jobs in the given state ("ready","delayed","dead").
	Purge(ctx context.Context, state string) error
}

// Sentinel errors.
var (
	ErrQueueFull = brokerErr("queue full")
	ErrNotFound  = brokerErr("job not found")
)

type brokerErr string

func (e brokerErr) Error() string { return string(e) }
