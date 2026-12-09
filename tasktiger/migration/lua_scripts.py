"""
Lua scripts for the online scheduled-task migration between two independent
Redis instances.

The migration moves TaskTiger tasks in the SCHEDULED state (one-time
reservations) per queue from an *old* Redis to a *new* Redis while both
sides keep serving traffic. Three atomic steps are used per task:

1. ``MIGRATE_PREPARE`` (new Redis): reserves the target identity and writes a
   journal entry. No task payload is written yet, so a crashed prepare leaves
   no executable garbage behind.
2. ``MIGRATE_COMMIT`` (old Redis): atomically removes the task from the old
   SCHEDULED queue and records a forwarding marker with everything needed to
   reconstruct the task. From this point on the task can no longer be claimed
   on the old side, and the forwarding marker lets late lookups follow it.
3. ``MIGRATE_ACTIVATE`` (new Redis): atomically installs the payload, adds the
   task to the new SCHEDULED queue with its original score and records the
   original-id -> new-id mapping in the directory.

A reconciler can finish or roll back any interrupted migration using only the
journal (new Redis) and the forwarding markers (old Redis).

Migration key layout (``<mp>`` is the migration key prefix, default ``tmig``):

New Redis:
ZSET  <mp>:pending:<queue>        in-flight journal: new id -> scheduled score
HASH  <mp>:pending:<queue>:meta   in-flight journal: new id -> JSON meta
HASH  <mp>:dir:<queue>            directory: original id -> new id
HASH  <mp>:queue:<queue>          per-queue migration state

Old Redis:
HASH  <mp>:fwd:<queue>            forwarding: original id -> JSON record
"""

# KEYS = { pending_zset, pending_meta, task_key_oid, scheduled_zset,
#          queued_zset, active_zset, error_zset }
# ARGV = { oid, nid, score, mode, expected_existing, meta_json }
#
# mode is one of:
#   "fresh"  - oid is completely free on the new side
#   "merge"  - an identical logical task already exists on the new side
#   "remap"  - a different task already owns oid on the new side
#
# expected_existing is the exact payload the caller saw at task_key_oid when
# it chose the mode ("" when it saw none); the script refuses to run if the
# observed state changed, so the caller can re-plan against fresh data.
#
# Returns "ok" / "already" (idempotent retry) / "conflict" (re-plan).
MIGRATE_PREPARE = """
local pending_zset = KEYS[1]
local pending_meta = KEYS[2]
local task_key_oid = KEYS[3]
local scheduled_zset = KEYS[4]
local queued_zset = KEYS[5]
local active_zset = KEYS[6]
local error_zset = KEYS[7]

local oid = ARGV[1]
local nid = ARGV[2]
local score = ARGV[3]
local mode = ARGV[4]
local expected_existing = ARGV[5]
local meta_json = ARGV[6]

if redis.call('zscore', pending_zset, nid) then
    -- A journal entry already exists. It is only safe to continue if it
    -- describes the very same plan (idempotent retry of this prepare).
    local meta = redis.call('hget', pending_meta, nid)
    if meta == meta_json then
        -- Refresh the score in case the caller re-read a newer one.
        redis.call('zadd', pending_zset, score, nid)
        return 'already'
    end
    return 'conflict'
end

if mode == 'fresh' then
    if redis.call('exists', task_key_oid) == 1
        or redis.call('zscore', scheduled_zset, oid)
        or redis.call('zscore', queued_zset, oid)
        or redis.call('zscore', active_zset, oid)
        or redis.call('zscore', error_zset, oid) then
        return 'conflict'
    end
else
    local current = redis.call('get', task_key_oid) or ''
    if current ~= expected_existing then
        return 'conflict'
    end
end

redis.call('zadd', pending_zset, score, nid)
redis.call('hset', pending_meta, nid, meta_json)
return 'ok'
"""

# KEYS = { scheduled_zset, scheduled_set, queued_zset, active_zset,
#          task_key, executions_key, executions_count_key, fwd_hash }
# ARGV = { oid, queue, nid, now, mode }
#
# Atomically unschedules the task on the old side and writes the forwarding
# record (including the full payload and execution history) so the new side
# can always finish the migration, even after a crash.
#
# Returns:
#   {1, score, payload, executions[], executions_count}  task claimed
#   {0, hint}  task not scheduled anymore; hint is one of
#              "queued" / "active" / "payload_only" / "missing"
MIGRATE_COMMIT = """
local scheduled_zset = KEYS[1]
local scheduled_set = KEYS[2]
local queued_zset = KEYS[3]
local active_zset = KEYS[4]
local task_key = KEYS[5]
local executions_key = KEYS[6]
local executions_count_key = KEYS[7]
local fwd_hash = KEYS[8]

local oid = ARGV[1]
local queue = ARGV[2]
local nid = ARGV[3]
local now = ARGV[4]
local mode = ARGV[5]

local score = redis.call('zscore', scheduled_zset, oid)
if not score then
    if redis.call('zscore', queued_zset, oid) then
        return {'0', 'queued'}
    end
    if redis.call('zscore', active_zset, oid) then
        return {'0', 'active'}
    end
    if redis.call('exists', task_key) == 1 then
        return {'0', 'payload_only'}
    end
    return {'0', 'missing'}
end

local payload = redis.call('get', task_key)
local executions = redis.call('lrange', executions_key, 0, -1)
local executions_count = redis.call('get', executions_count_key)

redis.call('zrem', scheduled_zset, oid)
if redis.call('zcard', scheduled_zset) == 0 then
    redis.call('srem', scheduled_set, queue)
end
redis.call('del', task_key, executions_key, executions_count_key)
redis.call('hset', fwd_hash, oid, cjson.encode({
    nid = nid,
    ts = score,
    at = now,
    mode = mode,
    payload = payload,
    executions = executions,
    executions_count = executions_count
}))

return {'1', score, payload, executions, executions_count}
"""

# KEYS = { pending_zset, pending_meta, dir_hash, scheduled_zset, scheduled_set,
#          task_key_nid, executions_key, executions_count_key }
# ARGV = { nid, oid, queue, score, payload, mode, executions_count,
#          execution1, execution2, ... }
#
# Atomically installs the task on the new side. The score is the exact score
# the task had on the old side when it was committed, so the task never runs
# earlier than its confirmed time.
#
# Returns "ok" / "already" (idempotent retry) / "not_prepared" /
# "member_exists" (a same-id member appeared between prepare and activate;
# the journal entry is left untouched so the caller can re-plan and retry).
MIGRATE_ACTIVATE = """
local pending_zset = KEYS[1]
local pending_meta = KEYS[2]
local dir_hash = KEYS[3]
local scheduled_zset = KEYS[4]
local scheduled_set = KEYS[5]
local task_key_nid = KEYS[6]
local executions_key = KEYS[7]
local executions_count_key = KEYS[8]

local nid = ARGV[1]
local oid = ARGV[2]
local queue = ARGV[3]
local score = ARGV[4]
local payload = ARGV[5]
local mode = ARGV[6]
local executions_count = ARGV[7]

if not redis.call('zscore', pending_zset, nid) then
    if redis.call('hget', dir_hash, oid) == nid
        and redis.call('zscore', scheduled_zset, nid) then
        return 'already'
    end
    return 'not_prepared'
end

if mode == 'merge' then
    -- The identical task already lives here; never disturb its payload.
    if redis.call('exists', task_key_nid) == 0 then
        redis.call('set', task_key_nid, payload)
    end
else
    if redis.call('exists', task_key_nid) == 1
        or redis.call('zscore', scheduled_zset, nid) then
        return 'member_exists'
    end
    redis.call('set', task_key_nid, payload)
end

-- For "merge" this is a no-op when the member already exists, keeping the
-- earliest confirmed time (mirroring TaskTiger's unique zadd-nx semantics).
if not redis.call('zscore', scheduled_zset, nid) then
    redis.call('zadd', scheduled_zset, score, nid)
end
redis.call('sadd', scheduled_set, queue)

if executions_count ~= '' and redis.call('exists', executions_count_key) == 0 then
    for i = 8, #ARGV do
        redis.call('rpush', executions_key, ARGV[i])
    end
    redis.call('set', executions_count_key, executions_count)
end

redis.call('hset', dir_hash, oid, nid)
redis.call('zrem', pending_zset, nid)
redis.call('hdel', pending_meta, nid)
return 'ok'
"""

# KEYS = { pending_zset, pending_meta }
# ARGV = { nid, meta_json }
#
# Removes a journal entry. Only used when the task was *not* committed on the
# old side (cancelled or claimed there), so there is nothing to install.
MIGRATE_ROLLBACK = """
local pending_zset = KEYS[1]
local pending_meta = KEYS[2]

local nid = ARGV[1]
local meta_json = ARGV[2]

if redis.call('hget', pending_meta, nid) ~= meta_json then
    return 'not_prepared'
end
redis.call('zrem', pending_zset, nid)
redis.call('hdel', pending_meta, nid)
return 'ok'
"""
