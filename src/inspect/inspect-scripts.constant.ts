import { BULLMQ_KEYS as K } from '../orphan-cleanup/constants/bullmq-keys.constant';

/**
 * A queue health snapshot in ONE script: the count of each index, the age of the
 * oldest waiting job, the overdue of the earliest delayed job, active jobs without a lock — at one
 * moment by Redis server time, with no drift between commands.
 *
 * KEYS — status indexes in `INSPECT_STATUSES` order. ARGV: the queue prefix with
 * `:`, the active scan cap. Job hashes and `:lock` are built in the script from the
 * prefix — as BullMQ itself and the cleanup do (in a cluster — the slot of the prefix's hash tag).
 *
 * Reply: `{now, counts..., oldestWaitTimestamp|-1, delayedWakeAt|-1, paused 0|1,
 * activeScanned, number of wrong-type keys, those keys..., stuck...}`.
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
for _, i in ipairs({ 1, 3 }) do
  if usable[i] then
    local tail = redis.call('LINDEX', KEYS[i], -1)
    if tail then
      local ts = tonumber(redis.call('HGET', prefix .. tail, '${K.JOB_TIMESTAMP_FIELD}'))
      if ts and (oldest < 0 or ts < oldest) then
        oldest = ts
      end
    end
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
