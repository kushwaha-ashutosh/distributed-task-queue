package broker

// All state-transition logic lives in these Lua scripts.
// Each script is one atomic Redis operation.

const luaEnqueue = `
-- KEYS[1] = q:count   KEYS[2] = q:ready   KEYS[3] = q:delayed
-- KEYS[4] = job:{id}
-- ARGV[1] = cap        ARGV[2] = jobID      ARGV[3] = payload (JSON)
-- ARGV[4] = priority   ARGV[5] = maxAttempts ARGV[6] = tsMs
-- ARGV[7] = delayMs    ARGV[8] = queue       ARGV[9] = score (ready score)
-- ARGV[10]= dueMs      ARGV[11]= createdAtMs
local count = tonumber(redis.call('GET', KEYS[1]) or 0)
local cap   = tonumber(ARGV[1])
if cap > 0 and count >= cap then
  return {err='queue full'}
end
-- Store the job hash
redis.call('HSET', KEYS[4],
  'id',          ARGV[2],
  'payload',     ARGV[3],
  'priority',    ARGV[4],
  'max_attempts',ARGV[5],
  'attempts',    '0',
  'queue',       ARGV[8],
  'created_at',  ARGV[11],
  'last_err',    '',
  'state',       'ready'
)
local delayMs = tonumber(ARGV[7])
if delayMs > 0 then
  redis.call('HSET', KEYS[4], 'state', 'delayed')
  redis.call('ZADD', KEYS[3], ARGV[10], ARGV[2])
else
  redis.call('ZADD', KEYS[2], ARGV[9], ARGV[2])
end
redis.call('INCR', KEYS[1])
return 1
`

const luaClaim = `
-- KEYS[1] = q:ready   KEYS[2] = q:inflight   KEYS[3] = prefix "job:"
-- ARGV[1] = leaseDeadlineMs   ARGV[2] = nowMs
local res = redis.call('ZPOPMIN', KEYS[1], 1)
if #res == 0 then return nil end
local jobID = res[1]
local key = KEYS[3] .. jobID
local attempts = redis.call('HINCRBY', key, 'attempts', 1)
redis.call('HSET', key, 'state', 'inflight')
redis.call('ZADD', KEYS[2], ARGV[1], jobID)
-- return all fields as flat list
return redis.call('HGETALL', key)
`

const luaAck = `
-- KEYS[1] = q:inflight   KEYS[2] = q:count   KEYS[3] = job key   KEYS[4] = q:stats:completed
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('DEL', KEYS[3])
redis.call('DECR', KEYS[2])
redis.call('INCR', KEYS[4])
return 1
`

const luaReschedule = `
-- KEYS[1]=q:inflight KEYS[2]=q:delayed KEYS[3]=q:dead KEYS[4]=q:count KEYS[5]=job key
-- KEYS[6]=q:stats:failed  KEYS[7]=q:stats:dead
-- ARGV[1]=jobID  ARGV[2]=attempts  ARGV[3]=maxAttempts
-- ARGV[4]=backoffMs  ARGV[5]=dueMs  ARGV[6]=errMsg
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('HSET', KEYS[5], 'last_err', ARGV[6])
redis.call('INCR', KEYS[6])
local attempts = tonumber(ARGV[2])
local maxAtt   = tonumber(ARGV[3])
if attempts >= maxAtt then
  redis.call('HSET', KEYS[5], 'state', 'dead')
  redis.call('RPUSH', KEYS[3], ARGV[1])
  redis.call('DECR', KEYS[4])
  redis.call('INCR', KEYS[7])
  return 'dead'
end
redis.call('HSET', KEYS[5], 'state', 'delayed')
redis.call('ZADD', KEYS[2], ARGV[5], ARGV[1])
return 'delayed'
`

const luaPromoteDue = `
-- KEYS[1]=q:delayed  KEYS[2]=q:ready
-- ARGV[1]=nowMs  ARGV[2]=batch  ARGV[3]=maxPrio  ARGV[4]=scale
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
local moved = 0
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  local prio = tonumber(redis.call('HGET', 'job:' .. id, 'priority') or 5)
  local ts   = tonumber(redis.call('HGET', 'job:' .. id, 'created_at') or 0)
  local score = (tonumber(ARGV[3]) - prio) * tonumber(ARGV[4]) + ts
  redis.call('HSET', 'job:' .. id, 'state', 'ready')
  redis.call('ZADD', KEYS[2], score, id)
  moved = moved + 1
end
return moved
`

const luaReapExpired = `
-- KEYS[1]=q:inflight  KEYS[2]=q:ready  KEYS[3]=q:dead  KEYS[4]=q:count
-- ARGV[1]=nowMs  ARGV[2]=batch  ARGV[3]=maxPrio  ARGV[4]=scale
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
local reaped = 0
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  local key      = 'job:' .. id
  local attempts = tonumber(redis.call('HGET', key, 'attempts') or 0)
  local maxAtt   = tonumber(redis.call('HGET', key, 'max_attempts') or 3)
  if attempts >= maxAtt then
    redis.call('HSET', key, 'state', 'dead')
    redis.call('RPUSH', KEYS[3], id)
    redis.call('DECR', KEYS[4])
  else
    local prio  = tonumber(redis.call('HGET', key, 'priority') or 5)
    local ts    = tonumber(redis.call('HGET', key, 'created_at') or 0)
    local score = (tonumber(ARGV[3]) - prio) * tonumber(ARGV[4]) + ts
    redis.call('HSET', key, 'state', 'ready')
    redis.call('ZADD', KEYS[2], score, id)
  end
  reaped = reaped + 1
end
return reaped
`
