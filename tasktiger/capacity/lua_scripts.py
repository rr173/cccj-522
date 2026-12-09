"""
Lua scripts used by the cross-Redis capacity pool.

The capacity pool stores all of its state in a *coordinator* Redis so that the
quota for an inspection line is enforced globally, even though the actual
TaskTiger tasks live in several independent backend Redis instances.

Redis keys per inspection line (``<prefix>`` defaults to ``tcap``):

STRING  <prefix>:line:<line_id>:quota      configured quota for the line
ZSET    <prefix>:line:<line_id>:slots      one member per occupied slot
                                           (member = task id, score =
                                           acquisition timestamp)
HASH    <prefix>:line:<line_id>:dedupidx   dedup identity -> task id of the
                                           slot currently holding it
HASH    <prefix>:line:<line_id>:taskidx    task id -> line id, so workers can
                                           release a slot knowing only the id
HASH    <prefix>:taskidx                   global task id -> line id index for
                                           O(1) worker-side slot release
HASH    <prefix>:slot:<task_id>            slot details: line, backend,
                                           dedup (optional), acquired_at
SET     <prefix>:backends                  registered backend ids
HASH    <prefix>:backend:<backend_id>      backend metadata (status, url,
                                           queue, updated_at)

All mutating operations below are implemented as Lua scripts, i.e. they run
atomically on the coordinator. In particular, two registrars racing for the
last slot can never both succeed.
"""

# KEYS = { slots_key, quota_key, dedup_key, dedup_idx_key }
# ARGV = { task_id, now, dedup_identity ("" if not unique) }
#
# Returns:
#   {1, used}                       new slot acquired
#   {2, used, existing_task_id}     duplicate of an in-flight unique
#                                   registration; no slot consumed
#   {0, used}                       quota exhausted, rejected
#  {-1}                              line has no configured quota
ACQUIRE_SLOT = """
local slots_key = KEYS[1]
local quota_key = KEYS[2]
local dedup_key = KEYS[3]
local dedup_idx_key = KEYS[4]

local task_id = ARGV[1]
local now = tonumber(ARGV[2])
local dedup_identity = ARGV[3]

local quota = redis.call('get', quota_key)
if not quota then
    return {-1}
end
quota = tonumber(quota)

-- Re-registering the same unique material while the previous batch still
-- occupies a slot follows the existing unique semantics and never consumes an
-- additional slot.
if dedup_identity ~= '' then
    if redis.call('sismember', dedup_key, dedup_identity) == 1 then
        local existing = redis.call('hget', dedup_idx_key, dedup_identity)
        return {2, redis.call('zcard', slots_key), existing}
    end
end

local used = redis.call('zcard', slots_key)
if used >= quota then
    return {0, used}
end

redis.call('zadd', slots_key, now, task_id)
if dedup_identity ~= '' then
    redis.call('sadd', dedup_key, dedup_identity)
    redis.call('hset', dedup_idx_key, dedup_identity, task_id)
end
return {1, used + 1}
"""

# KEYS = { slot_hash_key, slots_key, taskidx_key, global_taskidx_key }
# ARGV = { task_id, line_id, backend_id, dedup_identity, now }
# Returns 1 if the slot details were stored, 0 if the slot no longer exists
# (e.g. it was reclaimed in the meantime).
BIND_SLOT = """
local slot_hash_key = KEYS[1]
local slots_key = KEYS[2]
local taskidx_key = KEYS[3]
local global_taskidx_key = KEYS[4]

local task_id = ARGV[1]

if redis.call('zscore', slots_key, task_id) == false then
    return 0
end

redis.call('hset', slot_hash_key,
    'line', ARGV[2],
    'backend', ARGV[3],
    'dedup', ARGV[4],
    'acquired_at', ARGV[5])
redis.call('hset', taskidx_key, task_id, ARGV[2])
redis.call('hset', global_taskidx_key, task_id, ARGV[2])
return 1
"""

# KEYS = { slot_hash_key, slots_key, dedup_key, dedup_idx_key, taskidx_key,
#          global_taskidx_key }
# ARGV = { task_id }
# Idempotent: releasing an unknown / already released slot is a no-op.
# Returns 1 if a slot was released, 0 otherwise.
RELEASE_SLOT = """
local slot_hash_key = KEYS[1]
local slots_key = KEYS[2]
local dedup_key = KEYS[3]
local dedup_idx_key = KEYS[4]
local taskidx_key = KEYS[5]
local global_taskidx_key = KEYS[6]

local task_id = ARGV[1]

local removed = redis.call('zrem', slots_key, task_id)
local dedup = redis.call('hget', slot_hash_key, 'dedup')
redis.call('del', slot_hash_key)
redis.call('hdel', taskidx_key, task_id)
redis.call('hdel', global_taskidx_key, task_id)
if dedup and dedup ~= '' then
    redis.call('srem', dedup_key, dedup)
    redis.call('hdel', dedup_idx_key, dedup)
end
return removed
"""

# KEYS = { quota_key }
# ARGV = { quota }
SET_QUOTA = """
redis.call('set', KEYS[1], ARGV[1])
return 1
"""

# KEYS = { slots_key, quota_key }
# Returns { quota (or -1 if unconfigured), used, remaining }
GET_CAPACITY = """
local slots_key = KEYS[1]
local quota_key = KEYS[2]

local quota = redis.call('get', quota_key)
if not quota then
    return {-1, 0, 0}
end
local used = redis.call('zcard', slots_key)
return {tonumber(quota), used, tonumber(quota) - used}
"""

# KEYS = { backends_set, backend_hash }
# ARGV = { backend_id, url, queue, status, now }
REGISTER_BACKEND = """
local backends_set = KEYS[1]
local backend_hash = KEYS[2]

redis.call('sadd', backends_set, ARGV[1])
redis.call('hset', backend_hash,
    'url', ARGV[2],
    'queue', ARGV[3],
    'status', ARGV[4],
    'updated_at', ARGV[5])
return 1
"""

# KEYS = { backend_hash }
# ARGV = { status, now }
SET_BACKEND_STATUS = """
local backend_hash = KEYS[1]
if redis.call('exists', backend_hash) == 0 then
    return 0
end
redis.call('hset', backend_hash, 'status', ARGV[1], 'updated_at', ARGV[2])
return 1
"""
