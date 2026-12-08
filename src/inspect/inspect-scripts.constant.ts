import { BULLMQ_KEYS as K } from '../orphan-cleanup/constants/bullmq-keys.constant';

/**
 * A queue health snapshot in ONE script: the count of each index, the age of the
 * oldest waiting job, the overdue of the earliest delayed job, active jobs without a lock — at one
 * moment by Redis server time, with no drift between commands.
 *
 * KEYS — status indexes in `INSPECT_STATUSES` order. ARGV: the queue prefix with
 * `:`, the active scan cap, the expected type of each index, the waiting scan cap. Job hashes and
 * `:lock` are built in the script from the prefix — as BullMQ itself and the cleanup do (in a
 * cluster — the slot of the prefix's hash tag).
 *
 * Reply: `{now, counts..., oldestWaitTimestamp|-1, delayedWakeAt|-1, paused 0|1,
 * failedTotal|-1, known 0|1, activeScanned, number of wrong-type keys, those keys..., stuck...}`.
 *
 * The oldest waiting job: a Worker takes from the TAIL of `wait` (`RPOPLPUSH`); a plain job is
 * pushed at the head (`LPUSH`), a `lifo` one at the tail (`RPUSH`). So the oldest plain job sits
 * right before the lifo ones at the tail end, and the oldest lifo one there too, or at the head when
 * only lifo jobs wait: the head and the last `maxWaitScan` are read. `prioritized` is scored
 * `priority · 2^32 + counter`: the first job of each priority level is that level's oldest, and up
 * to `maxWaitScan` levels are read. `failedTotal` is BullMQ's own failure counter
 * (`<prefix>metrics:failed`, field `count`), present when Workers collect metrics. `known` — the
 * queue has any key in Redis (`meta`, `id` or an index): a prefix with none is a typo or a queue
 * kept elsewhere, not an empty queue.
 * The wake-up time of a delayed job is the BullMQ 5 and 6 delayed score: `wakeAt * 0x1000 + counter`.
 * Pause is the `paused` field of the `meta` hash (BullMQ 5 and 6; in 6 the waiting jobs stay in `wait` meanwhile).
 *
 * Waiting jobs are the tails of `wait` AND `paused`: BullMQ 5 on pause moves waiting jobs to
 * `paused` (RENAME) and puts new ones there. Active — from the TAIL: a worker takes a job with
 * `RPOPLPUSH wait active`, a new one goes to the head, the oldest (and most
 * likely stuck) are at the tail. A wrong-type index is not read (WRONGTYPE
 * would fail the whole snapshot) and is named in the reply: the "0" behind it does not mean "empty".
 */
export const INSPECT_SCRIPTS = {
  queueHealth: `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local prefix = ARGV[1]
local maxActive = tonumber(ARGV[2])
local maxWait = tonumber(ARGV[3 + #KEYS])
local reply = { now }
local usable = {}
local unexpected = {}
for i, key in ipairs(KEYS) do
  local kind = redis.call('TYPE', key)['ok']
  local expected = ARGV[2 + i]
  usable[i] = kind == expected
  if kind ~= 'none' and kind ~= expected then
    unexpected[#unexpected + 1] = key
  end
  if not usable[i] then
    reply[#reply + 1] = 0
  elseif kind == 'list' then
    reply[#reply + 1] = redis.call('LLEN', key)
  else
    reply[#reply + 1] = redis.call('ZCARD', key)
  end
end
local oldest = -1
local function consider(id)
  local ts = tonumber(redis.call('HGET', prefix .. id, '${K.JOB_TIMESTAMP_FIELD}'))
  if ts and (oldest < 0 or ts < oldest) then
    oldest = ts
  end
end
for _, i in ipairs({ 1, 3 }) do
  if usable[i] then
    local head = redis.call('LINDEX', KEYS[i], 0)
    if head then
      consider(head)
    end
    for _, id in ipairs(redis.call('LRANGE', KEYS[i], -maxWait, -1)) do
      consider(id)
    end
  end
end
if usable[5] then
  local from = '-inf'
  for _ = 1, maxWait do
    local first = redis.call('ZRANGEBYSCORE', KEYS[5], from, '+inf', 'WITHSCORES', 'LIMIT', 0, 1)
    if not first[1] then
      break
    end
    consider(first[1])
    from = string.format('%.0f', (math.floor(tonumber(first[2]) / 4294967296) + 1) * 4294967296)
  end
end
reply[#reply + 1] = oldest
local wake = -1
if usable[4] then
  local first = redis.call('ZRANGE', KEYS[4], 0, 0, 'WITHSCORES')
  if first[2] then
    wake = math.floor(tonumber(first[2]) / 4096)
  end
end
reply[#reply + 1] = wake
local meta = prefix .. '${K.NESTED_QUEUE_META_SUFFIX}'
if redis.call('TYPE', meta)['ok'] == 'hash' and redis.call('HEXISTS', meta, '${K.QUEUE_PAUSED_FIELD}') == 1 then
  reply[#reply + 1] = 1
else
  reply[#reply + 1] = 0
end
local failedMetrics = prefix .. 'metrics:failed'
local failedTotal = -1
if redis.call('TYPE', failedMetrics)['ok'] == 'hash' then
  failedTotal = tonumber(redis.call('HGET', failedMetrics, 'count')) or -1
end
reply[#reply + 1] = failedTotal
local known = redis.call('EXISTS', meta, prefix .. '${K.NESTED_QUEUE_ID_SUFFIX}') > 0
for i = 1, #KEYS do
  known = known or redis.call('EXISTS', KEYS[i]) == 1
end
reply[#reply + 1] = known and 1 or 0
local active = {}
if usable[2] then
  active = redis.call('LRANGE', KEYS[2], -maxActive, -1)
end
reply[#reply + 1] = #active
reply[#reply + 1] = #unexpected
for _, key in ipairs(unexpected) do
  reply[#reply + 1] = key
end
for i = #active, 1, -1 do
  local id = active[i]
  if redis.call('EXISTS', prefix .. id .. ':${K.JOB_LOCK_SUFFIX}') == 0 then
    reply[#reply + 1] = id
  end
end
return reply
`,
} as const;
