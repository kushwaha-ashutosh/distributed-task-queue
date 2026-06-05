package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/shali/dtq/internal/clock"
)

const (
	keyReady    = "q:ready"
	keyDelayed  = "q:delayed"
	keyInflight = "q:inflight"
	keyDead          = "q:dead"
	keyCount         = "q:count"
	keyStatsCompleted = "q:stats:completed"
	keyStatsFailed    = "q:stats:failed"
	keyStatsDead      = "q:stats:dead"
	jobPrefix        = "job:"

	promoteBatch = 100
	reapBatch    = 100
	scoreScale   = 1e13
)

// RedisBroker implements Broker against a Redis instance.
type RedisBroker struct {
	rdb      redis.UniversalClient
	clk      clock.Clock
	cap      int64         // max non-terminal jobs (0 = unlimited)
	visMS    int64         // visibility timeout in ms
	baseBack time.Duration // base backoff for retries

	// pre-loaded scripts
	enqueue    *redis.Script
	claim      *redis.Script
	ack        *redis.Script
	reschedule *redis.Script
	promoteDue *redis.Script
	reapExp    *redis.Script
}

// Config holds RedisBroker configuration.
type Config struct {
	Redis      redis.UniversalClient
	Clock      clock.Clock
	Cap        int64
	VisTimeout time.Duration // visibility timeout
	BaseBack   time.Duration // base backoff for retries
}

func NewRedisBroker(cfg Config) *RedisBroker {
	clk := cfg.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	vis := cfg.VisTimeout
	if vis == 0 {
		vis = 30 * time.Second
	}
	base := cfg.BaseBack
	if base == 0 {
		base = 1 * time.Second
	}
	return &RedisBroker{
		rdb:        cfg.Redis,
		clk:        clk,
		cap:        cfg.Cap,
		visMS:      vis.Milliseconds(),
		baseBack:   base,
		enqueue:    redis.NewScript(luaEnqueue),
		claim:      redis.NewScript(luaClaim),
		ack:        redis.NewScript(luaAck),
		reschedule: redis.NewScript(luaReschedule),
		promoteDue: redis.NewScript(luaPromoteDue),
		reapExp:    redis.NewScript(luaReapExpired),
	}
}

func jobKey(id string) string { return jobPrefix + id }

func priorityScore(priority int, tsMs int64) float64 {
	return (float64(MaxPriority)-float64(priority))*scoreScale + float64(tsMs)
}

func (b *RedisBroker) Enqueue(ctx context.Context, job *Job, opts EnqueueOptions) error {
	now := b.clk.Now()
	tsMs := now.UnixMilli()
	dueMs := tsMs + opts.Delay.Milliseconds()

	payload, err := json.Marshal(job.Payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}
	score := priorityScore(opts.Priority, tsMs)

	keys := []string{keyCount, keyReady, keyDelayed, jobKey(job.ID)}
	args := []interface{}{
		b.cap,
		job.ID,
		string(payload),
		opts.Priority,
		opts.MaxAttempts,
		tsMs,
		opts.Delay.Milliseconds(),
		job.Queue,
		score,
		dueMs,
		tsMs,
	}
	err = b.enqueue.Run(ctx, b.rdb, keys, args...).Err()
	if err != nil && err.Error() == "queue full" {
		return ErrQueueFull
	}
	return err
}

func (b *RedisBroker) Claim(ctx context.Context, visibilityTimeout int64) (*Job, error) {
	now := b.clk.Now()
	nowMs := now.UnixMilli()
	vis := visibilityTimeout
	if vis == 0 {
		vis = b.visMS
	}
	leaseDeadlineMs := nowMs + vis

	keys := []string{keyReady, keyInflight, jobPrefix}
	res, err := b.claim.Run(ctx, b.rdb, keys, leaseDeadlineMs, nowMs).StringSlice()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim script: %w", err)
	}
	return jobFromHGetAll(res)
}

func (b *RedisBroker) Ack(ctx context.Context, jobID string) error {
	keys := []string{keyInflight, keyCount, jobKey(jobID), keyStatsCompleted}
	return b.ack.Run(ctx, b.rdb, keys, jobID).Err()
}

func (b *RedisBroker) Reschedule(ctx context.Context, jobID string, errMsg string) error {
	job, err := b.GetJob(ctx, jobID)
	if err != nil {
		return err
	}
	backoffMs := computeBackoffMs(b.baseBack, job.Attempts)
	dueMs := b.clk.Now().UnixMilli() + backoffMs

	keys := []string{keyInflight, keyDelayed, keyDead, keyCount, jobKey(jobID), keyStatsFailed, keyStatsDead}
	args := []interface{}{jobID, job.Attempts, job.MaxAttempts, backoffMs, dueMs, errMsg}
	return b.reschedule.Run(ctx, b.rdb, keys, args...).Err()
}

func (b *RedisBroker) GetJob(ctx context.Context, jobID string) (*Job, error) {
	res, err := b.rdb.HGetAll(ctx, jobKey(jobID)).Result()
	if err != nil {
		return nil, err
	}
	if len(res) == 0 {
		return nil, ErrNotFound
	}
	return jobFromMap(res)
}

func (b *RedisBroker) Cancel(ctx context.Context, jobID string) error {
	pipe := b.rdb.Pipeline()
	pipe.ZRem(ctx, keyReady, jobID)
	pipe.ZRem(ctx, keyDelayed, jobID)
	cmds, err := pipe.Exec(ctx)
	if err != nil {
		return err
	}
	removed := int64(0)
	for _, cmd := range cmds {
		if z, ok := cmd.(*redis.IntCmd); ok {
			removed += z.Val()
		}
	}
	if removed > 0 {
		b.rdb.Del(ctx, jobKey(jobID))
		b.rdb.Decr(ctx, keyCount)
	}
	return nil
}

func (b *RedisBroker) PromoteDue(ctx context.Context) (int, error) {
	nowMs := b.clk.Now().UnixMilli()
	keys := []string{keyDelayed, keyReady}
	n, err := b.promoteDue.Run(ctx, b.rdb, keys,
		nowMs, promoteBatch, MaxPriority, int64(scoreScale)).Int()
	return n, err
}

func (b *RedisBroker) ReapExpired(ctx context.Context) (int, error) {
	nowMs := b.clk.Now().UnixMilli()
	keys := []string{keyInflight, keyReady, keyDead, keyCount}
	n, err := b.reapExp.Run(ctx, b.rdb, keys,
		nowMs, reapBatch, MaxPriority, int64(scoreScale)).Int()
	return n, err
}

func (b *RedisBroker) Depths(ctx context.Context) (map[string]int64, error) {
	pipe := b.rdb.Pipeline()
	readyCmd     := pipe.ZCard(ctx, keyReady)
	delCmd        := pipe.ZCard(ctx, keyDelayed)
	infCmd        := pipe.ZCard(ctx, keyInflight)
	deadCmd       := pipe.LLen(ctx, keyDead)
	completedCmd  := pipe.Get(ctx, keyStatsCompleted)
	failedCmd     := pipe.Get(ctx, keyStatsFailed)
	totalDeadCmd  := pipe.Get(ctx, keyStatsDead)
	_, err := pipe.Exec(ctx)
	if err != nil && err != redis.Nil {
		return nil, err
	}
	toInt := func(cmd *redis.StringCmd) int64 {
		v, _ := cmd.Int64()
		return v
	}
	return map[string]int64{
		"ready":              readyCmd.Val(),
		"delayed":            delCmd.Val(),
		"inflight":           infCmd.Val(),
		"dead":               deadCmd.Val(),
		"total_completed":    toInt(completedCmd),
		"total_failed":       toInt(failedCmd),
		"total_dead":         toInt(totalDeadCmd),
	}, nil
}

func (b *RedisBroker) PeekDead(ctx context.Context, n int64) ([]string, error) {
	return b.rdb.LRange(ctx, keyDead, 0, n-1).Result()
}

func (b *RedisBroker) RequeueFromDead(ctx context.Context, n int64) (int64, error) {
	var moved int64
	for i := int64(0); i < n; i++ {
		id, err := b.rdb.LPop(ctx, keyDead).Result()
		if err == redis.Nil {
			break
		}
		if err != nil {
			return moved, err
		}
		job, err := b.GetJob(ctx, id)
		if err != nil {
			continue
		}
		score := priorityScore(job.Priority, b.clk.Now().UnixMilli())
		b.rdb.HSet(ctx, jobKey(id), "state", "ready", "attempts", 0, "last_err", "")
		b.rdb.ZAdd(ctx, keyReady, redis.Z{Score: score, Member: id})
		b.rdb.Incr(ctx, keyCount)
		moved++
	}
	return moved, nil
}

func (b *RedisBroker) Purge(ctx context.Context, state string) error {
	switch state {
	case "ready":
		ids, _ := b.rdb.ZRange(ctx, keyReady, 0, -1).Result()
		if len(ids) > 0 {
			for _, id := range ids {
				b.rdb.Del(ctx, jobKey(id))
			}
			b.rdb.DecrBy(ctx, keyCount, int64(len(ids)))
		}
		return b.rdb.Del(ctx, keyReady).Err()
	case "delayed":
		ids, _ := b.rdb.ZRange(ctx, keyDelayed, 0, -1).Result()
		if len(ids) > 0 {
			for _, id := range ids {
				b.rdb.Del(ctx, jobKey(id))
			}
			b.rdb.DecrBy(ctx, keyCount, int64(len(ids)))
		}
		return b.rdb.Del(ctx, keyDelayed).Err()
	case "dead":
		ids, _ := b.rdb.LRange(ctx, keyDead, 0, -1).Result()
		for _, id := range ids {
			b.rdb.Del(ctx, jobKey(id))
		}
		return b.rdb.Del(ctx, keyDead).Err()
	default:
		return fmt.Errorf("unknown state: %s", state)
	}
}

// --- helpers ---

func computeBackoffMs(base time.Duration, attempts int) int64 {
	// full jitter: random in [0, base * 2^attempts]
	maxMs := float64(base.Milliseconds()) * math.Pow(2, float64(attempts))
	if maxMs > float64(5*60*1000) {
		maxMs = float64(5 * 60 * 1000) // cap at 5 min
	}
	return int64(rand.Float64() * maxMs)
}

func jobFromHGetAll(pairs []string) (*Job, error) {
	m := make(map[string]string, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		m[pairs[i]] = pairs[i+1]
	}
	return jobFromMap(m)
}

func jobFromMap(m map[string]string) (*Job, error) {
	j := &Job{}
	j.ID = m["id"]
	j.Queue = m["queue"]
	j.State = m["state"]
	j.LastErr = m["last_err"]

	var raw json.RawMessage
	if err := json.Unmarshal([]byte(m["payload"]), &raw); err == nil {
		j.Payload = []byte(raw)
	} else {
		j.Payload = []byte(m["payload"])
	}

	if v, err := strconv.Atoi(m["priority"]); err == nil {
		j.Priority = v
	}
	if v, err := strconv.Atoi(m["max_attempts"]); err == nil {
		j.MaxAttempts = v
	}
	if v, err := strconv.Atoi(m["attempts"]); err == nil {
		j.Attempts = v
	}
	if v, err := strconv.ParseInt(m["created_at"], 10, 64); err == nil {
		j.CreatedAt = time.UnixMilli(v)
	}
	return j, nil
}
