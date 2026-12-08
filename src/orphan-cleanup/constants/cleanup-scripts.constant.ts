import { BULLMQ_KEYS as K } from './bullmq-keys.constant';
import { IS_QUEUE_LUA } from './is-queue-lua.constant';
import { ORPHAN_VERDICT as V } from './orphan-verdict.constant';

/** Values of the dryRun argument of the `checkAndDelete` script. */
export const DRY_RUN_ARG = { on: '1', off: '0' } as const;

/** Values of the "hash without timestamp already seen as an orphan" argument of the `checkAndDelete` script. */
export const UNTIMESTAMPED_ARG = { confirmed: '1', firstSight: '0' } as const;

/**
 * The LPOS cap argument of the `checkAndDelete` script: `0` means no cap (Redis itself
 * reads `MAXLEN 0` the same way), so the `maxListScan` setting is checked by the
 * constructor (an integer > 0 or Infinity), and Infinity is passed as this value.
 */
export const LIST_SCAN_ARG = { unbounded: '0' } as const;

/**
 * Cleanup Lua scripts. Keys known in advance go in `KEYS` (Redis Cluster
 * requires declaring keys, and all of them carry the queue prefix, that is, live in the slot of its
 * hash tag). Deduplication keys (`de:<id>`, `dn:<id>`) are built by the script itself from
 * the queue prefix and the `deid` field: the id is known only inside the script. BullMQ itself
 * does the same (removeDeduplicationKeyIfNeededOnRemoval.lua), and in a
 * cluster BullMQ works only with a hash tag in the prefix — the same keys in the same
 * slot.
 *
 * Probe on Redis 7.4 in cluster mode (14.11.2026): an undeclared key of THE SAME
 * slot is read and deleted by the script — both without a shebang and with `#!lua`; a refusal ("Script
 * attempted to access keys that do not hash to the same slot" or "non local
 * key") happens only for a key of another slot or another node. Redis has no "non declared
 * key" refusal. Dragonfly rejects undeclared keys by default, but
 * there BullMQ itself requires `--default_lua_flags=allow-undeclared-keys`: its
 * scripts build the same `de:`/`dn:` the same way. Declaring them in advance would mean
 * an extra `deid` request per candidate for the sake of an environment where the queue does not
 * work anyway.
 */
export const CLEANUP_SCRIPTS = {
  /**
   * Check and delete ONE hash atomically: between the check and the deletion the job
   * cannot appear in an index — the script is not interrupted.
   *
   * KEYS[1] — the job hash; KEYS[2 .. 1+I] — status indexes; KEYS[2+I ..] —
   * tails deleted together with the hash (without `:lock`).
   * ARGV: jobId, I, grace ms, dryRun ('1'/'0'), queue prefix with `:`,
   * LPOS cap (`0` means no cap).
   *
   * Indexes arrive in the order "sorted sets and sets first, lists
   * last": ZSCORE and SISMEMBER are O(log N) and O(1), while LPOS of a missing id is
   * a walk of the whole list (measured on Redis 7.4: 15 ms per million elements, and all
   * that time Redis answers nobody). A job from a huge `completed` outside the
   * snapshot is found by ZSCORE and never reaches the lists. With an LPOS cap
   * (`MAXLEN`) an id not found in the first N elements of a list longer than N means "could
   * not check", not "not in the list": the hash is NOT deleted.
   * The reply is a code from ORPHAN_VERDICT (codes and field names are substituted from constants,
   * not repeated as literals).
   *
   * Check order: type → indexes → age → deduplication. An index of an
   * unexpected type means "could not check", that is, do NOT delete: the type of a status
   * key changes between BullMQ versions, and skipping such an index would mean
   * "did not check, but deleted". A missing index key (`none`) is an empty index.
   *
   * Age is by `timestamp` against the server `TIME`. The field exists but is not a number —
   * the age is unknown: do not delete. No field — usually a late write into a
   * deleted job (storeJob.lua writes `timestamp` in the same HMSET that creates the
   * hash), but an internal hash of a FUTURE BullMQ version with a name
   * missing from the internal list looks the same: deleting it would break the queue. Such a hash
   * is deleted only with an explicit option and on the second observation
   * (ARGV[7] = UNTIMESTAMPED_ARG.confirmed is set by the caller); by
   * default — never.
   *
   * Positive shape: a hash with `timestamp` is deleted only if it also has the
   * `JOB_SHAPE_FIELDS` fields — storeJob.lua writes them in the same HMSET.
   *
   * A live `:lock` means "locked" (`locked`), before the indexes: a worker holds the job,
   * and this is an O(1) barrier regardless of whether the transition made it into an index.
   *
   * A nested queue is the FIRST check: for each `:` in the jobId the prefix before
   * it is checked as a BullMQ queue (`nestedQueue` below is the same function).
   * A BullMQ prefix may contain `:`, and the key `<prefix>:x:<id>` of queue `x` with
   * prefix `<prefix>` has the shape of an orphan of this queue with id `x:<id>`. The keys
   * `P:meta`/`P:id` are built in the script, like `de:`/`dn:` (see above): in a
   * cluster they are in the slot of the queue prefix's hash tag.
   */
  checkAndDelete: `
local jobKey = KEYS[1]
local jobId = ARGV[1]
local indexCount = tonumber(ARGV[2])
local graceMs = tonumber(ARGV[3])
local dryRun = ARGV[4] == '${DRY_RUN_ARG.on}'
local queuePrefix = ARGV[5]
local maxListScan = tonumber(ARGV[6])
local untimestampedConfirmed = ARGV[7] == '${UNTIMESTAMPED_ARG.confirmed}'
if redis.call('TYPE', jobKey)['ok'] ~= 'hash' then
  return ${V.notHash}
end
${IS_QUEUE_LUA}
local from = 1
while true do
  local colon = string.find(jobId, ':', from, true)
  if not colon then
    break
  end
  if isQueue(queuePrefix .. string.sub(jobId, 1, colon - 1)) then
    return ${V.nested}
  end
  from = colon + 1
end
if redis.call('EXISTS', jobKey .. ':${K.JOB_LOCK_SUFFIX}') == 1 then
  return ${V.locked}
end
-- A list longer than the cap, in whose head the id was not found: membership is not
-- checked. The decision comes after ALL indexes: the id may be found in the next one.
local listUnverified = false
for i = 2, 1 + indexCount do
  local index = KEYS[i]
  local kind = redis.call('TYPE', index)['ok']
  if kind == 'list' then
    if maxListScan > 0 then
      if redis.call('LPOS', index, jobId, 'MAXLEN', maxListScan) then
        return ${V.alive}
      end
      if redis.call('LLEN', index) > maxListScan then
        listUnverified = true
      end
    elseif redis.call('LPOS', index, jobId) then
      return ${V.alive}
    end
  elseif kind == 'zset' then
    if redis.call('ZSCORE', index, jobId) then
      return ${V.alive}
    end
  elseif kind == 'set' then
    if redis.call('SISMEMBER', index, jobId) == 1 then
      return ${V.alive}
    end
  elseif kind ~= 'none' then
    return ${V.unverifiable}
  end
end
if listUnverified then
  return ${V.unverifiable}
end
local fields = redis.call('HMGET', jobKey, '${K.JOB_TIMESTAMP_FIELD}', '${K.JOB_DEDUPLICATION_ID_FIELD}', ${K.JOB_SHAPE_FIELDS.map((field) => `'${field}'`).join(', ')})
if not fields[1] then
  -- Only what a late write into a deleted job leaves: every field is one BullMQ writes into a job hash.
  local known = { ${K.JOB_HASH_FIELDS.map((field) => `['${field}'] = true`).join(', ')} }
  if redis.call('HLEN', jobKey) > ${K.JOB_HASH_FIELDS.length} then
    return ${V.notJob}
  end
  for _, field in ipairs(redis.call('HKEYS', jobKey)) do
    if not known[field] then
      return ${V.notJob}
    end
  end
  if not untimestampedConfirmed then
    return ${V.untimestamped}
  end
end
if fields[1] then
  for i = 3, #fields do
    if not fields[i] then
      return ${V.notJob}
    end
  end
  local created = tonumber(fields[1])
  if not created then
    return ${V.unknownAge}
  end
  local t = redis.call('TIME')
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  if now - created < graceMs then
    return ${V.young}
  end
end
local dedupKey = nil
local dedupNextKey = nil
if fields[2] then
  dedupNextKey = queuePrefix .. '${K.DEDUPLICATION_NEXT_KEY_PREFIX}' .. fields[2]
  if redis.call('HGET', dedupNextKey, '${K.DEDUPLICATION_NEXT_JOB_ID_FIELD}') == jobId then
    return ${V.alive}
  end
  dedupKey = queuePrefix .. '${K.DEDUPLICATION_KEY_PREFIX}' .. fields[2]
end
-- The deferred next job (dn:<id>) that waited for this orphan to finish: dropped with its key.
local droppedNext = ''
if dedupKey and redis.call('GET', dedupKey) == jobId and redis.call('EXISTS', dedupNextKey) == 1 then
  droppedNext = dedupNextKey
end
if dryRun then
  return { ${V.wouldDelete}, droppedNext }
end
redis.call('DEL', jobKey)
for i = 2 + indexCount, #KEYS do
  redis.call('DEL', KEYS[i])
end
-- A deduplication key pointing at a deleted orphan would otherwise hold the deduplication id
-- forever (keepLastIfActive and the mode without ttl set it without
-- expiry): every new job with this id would silently be "deduplicated" into a
-- non-existent one. It is removed the same way BullMQ itself does when deleting a job —
-- together with dn:<id>, which was waiting for this (never-finishing) job to finish.
if dedupKey and redis.call('GET', dedupKey) == jobId then
  redis.call('DEL', dedupKey, dedupNextKey)
end
return { ${V.deleted}, droppedNext }
`,
  /**
   * KEYS — the queue's sorted-set indexes outside the snapshot (`maxSnapshotZsetSize`), all with the
   * queue prefix (one slot in a cluster). ARGV — candidate ids. Reply: per id 1 — it is in one of them
   * (alive), 0 — not. A job found here is not passed to `checkAndDelete`, whose batch is sized for
   * a walk of the lists that such a job never reaches.
   */
  inSortedSets: `
local reply = {}
for i, id in ipairs(ARGV) do
  reply[i] = 0
  for _, key in ipairs(KEYS) do
    if redis.call('TYPE', key)['ok'] == 'zset' and redis.call('ZSCORE', key, id) then
      reply[i] = 1
      break
    end
  end
end
return reply
`,
  /** KEYS[1] — the shared run state. Reply: `{seconds, microseconds}` of the server TIME, then the fields and values. */
  loadRunState: `
local t = redis.call('TIME')
local reply = { t[1], t[2] }
for _, item in ipairs(redis.call('HGETALL', KEYS[1])) do
  reply[#reply + 1] = item
end
return reply
`,
  /**
   * KEYS[1] — the run lock, KEYS[2] — the shared run state (the lock's hash tag: one slot). ARGV: the
   * lock token, the state TTL ms, then fields and values. Written only while OUR lock is held: a run
   * whose lock expired and was taken by another does not overwrite that run's state. Reply 1 — written.
   */
  saveRunState: `
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return 0
end
redis.call('DEL', KEYS[2])
for i = 3, #ARGV, 2 do
  redis.call('HSET', KEYS[2], ARGV[i], ARGV[i + 1])
end
if #ARGV > 2 then
  redis.call('PEXPIRE', KEYS[2], ARGV[2])
end
return 1
`,
  /**
   * KEYS[1] — `P:meta` (only for routing in a cluster: the slot of the prefix's hash tag).
   * ARGV[1] — prefix `P` of a possible nested queue. Reply: 1 — a BullMQ queue lives
   * under `P` (markers — `BULLMQ_KEYS.NESTED_QUEUE_*`), 0 — none. The same
   * function as in `checkAndDelete`.
   */
  nestedQueue: `${IS_QUEUE_LUA}
return isQueue(ARGV[1]) and 1 or 0
`,
  /** KEYS[1] — `<queue>:meta`. ARGV[1] — the version field. Reply — the value or nil. */
  readQueueVersion: `
return redis.call('HGET', KEYS[1], ARGV[1])
`,
  /** KEYS[1] — the run lock. ARGV: token, TTL ms. Reply: 1 — taken, 0 — held by another run. */
  acquireRunLock: `
if redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2], 'NX') then
  return 1
end
return 0
`,
  /** KEYS[1] — the run lock. ARGV: token. Only OUR OWN lock is released: an expired one taken by another run is not touched. */
  releaseRunLock: `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`,
} as const;
