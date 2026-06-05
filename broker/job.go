package broker

import "time"

// Priority levels — higher number = higher priority.
const (
	PriorityLow    = 1
	PriorityNormal = 5
	PriorityHigh   = 10
)

const MaxPriority = 10

// Job is the unit of work flowing through the queue.
type Job struct {
	ID          string
	Queue       string // logical queue name (unused in routing for v1, kept for observability)
	Payload     []byte
	Priority    int
	MaxAttempts int
	Attempts    int
	Delay       time.Duration // initial delay before first execution
	CreatedAt   time.Time
	State       string // "ready","delayed","inflight","done","dead"
	LastErr     string
}

// EnqueueOptions carries per-enqueue parameters.
type EnqueueOptions struct {
	Priority    int
	MaxAttempts int
	Delay       time.Duration
}

func DefaultEnqueueOptions() EnqueueOptions {
	return EnqueueOptions{
		Priority:    PriorityNormal,
		MaxAttempts: 3,
	}
}
