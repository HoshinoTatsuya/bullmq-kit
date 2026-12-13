import { LINE_DEFAULTS } from './line-defaults.constant';

/**
 * Group cap Lua scripts. Time is the Redis server `TIME`, not the replica clock:
 * replica clocks drift, and a slot TTL set by one replica would be considered
 * expired early by another. Each script first removes expired
 * holders, then sets the key TTL by the latest holder: the group key
 * comes from external input (project, IP), and without a TTL the key space
 * would grow without bound.
 *
 * All keys come only from `KEYS` (the script builds no names itself): in Redis Cluster
 * a script must declare every key, and the keys of one call must live in one
 * slot (for `acquireMany` — a shared hash tag in the prefix, `{app}:slots`).
 */
export const PRELUDE = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local function prune(key)
  redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
end
-- Live parked entries of the group's line, by its deadlines key when one is given (a GroupConcurrency
-- with \`line\`): a caller that is not in the line stands behind them, so the free slots go to the line
-- first. No key — no line, 0.
local function lineLoad(deadlines)
  if not deadlines then
    return 0
  end
  return redis.call('ZCOUNT', deadlines, '(' .. string.format('%.0f', now), '+inf')
end
-- The pause of a group by the prefix's pauses (a ZSET, member — the group name, score — when the pause
-- ends, server ms; 0 — it does not end by itself): that end, or nil when the group is not paused (never
-- paused, resumed, or its pause is over by Redis time). No key — no pauses known, nil.
local function pauseOf(pauses, name)
  if not pauses then
    return nil
  end
  local ends = redis.call('ZSCORE', pauses, name)
  if not ends then
    return nil
  end
  ends = tonumber(ends)
  if ends == 0 or ends > now then
    return ends
  end
  return nil
end
-- The retry hint of a paused group: when its pause ends; -1 — it never ends by itself.
local function pauseRetry(ends)
  if ends == 0 then
    return -1
  end
  return math.max(1, ends - now)
end
local function expireByLatest(key)
  local latest = redis.call('ZRANGE', key, -1, -1, 'WITHSCORES')
  if latest[2] then
    redis.call('PEXPIRE', key, math.max(1, tonumber(latest[2]) - now))
  end
end
-- In how many ms a slot frees up BY TTL if nobody releases theirs earlier.
-- An acquire succeeds when ZCARD < limit, so (ZCARD - limit + 1) of the
-- earliest holders must expire — we need the deadline of the holder at index ZCARD - limit:
-- a cap lowered below the number of holders waits not for the first one but for the N-th.
-- -1 — will never free up by TTL (limit 0: the group is closed).
local function retryAfter(key, limit)
  if limit <= 0 then
    return -1
  end
  local index = redis.call('ZCARD', key) - limit
  if index < 0 then
    return 0
  end
  local item = redis.call('ZRANGE', key, index, index, 'WITHSCORES')
  -- The index is always in [0, ZCARD - 1]: it is called with ZCARD >= limit > 0 in the same
  -- script, after prune, and the key does not change between ZCARD and ZRANGE (probed on
  -- Redis 7.4: all combinations of 0..6 holders and caps 0..7). The check guards
  -- against a future change of the index: a refusal with a reason instead of a nameless
  -- "arithmetic on a nil value"; not a silent hint that would hide the error,
  -- and not redis.error_reply: nested in the reply array, it would reach the client as an
  -- element, not as a refusal.
  if not item[2] then
    error('retryAfter: index ' .. index .. ' out of range for ' .. key)
  end
  return math.max(1, tonumber(item[2]) - now)
end
`;

export const GROUP_CONCURRENCY_SCRIPTS = {
  /**
   * KEYS[1] — the group; KEYS[2] — the prefix's pauses; KEYS[3] (optional) — the deadlines of its line:
   * its live entries count against the cap. ARGV: holder, TTL ms, cap (-1 — no cap), group name.
   * Reply `{code, retryAfterMs}`: code 1 — a new slot taken, 2 — the holder already
   * holds it (extended, no slot spent; also in a paused group: a running holder keeps its slot),
   * 0 — cap reached, 3 — the group is paused; retryAfterMs is meaningful only with 0 and 3 (-1 — will
   * not free up by TTL / the pause does not end by itself), otherwise -1.
   */
  acquire: `${PRELUDE}
local key = KEYS[1]
prune(key)
local deadline = now + tonumber(ARGV[2])
if redis.call('ZSCORE', key, ARGV[1]) then
  redis.call('ZADD', key, deadline, ARGV[1])
  expireByLatest(key)
  return {2, -1}
end
local paused = pauseOf(KEYS[2], ARGV[4])
if paused then
  return {3, pauseRetry(paused)}
end
local limit = tonumber(ARGV[3])
if limit >= 0 and redis.call('ZCARD', key) + lineLoad(KEYS[3]) >= limit then
  return {0, retryAfter(key, limit)}
end
redis.call('ZADD', key, deadline, ARGV[1])
expireByLatest(key)
return {1, -1}
`,
  /**
   * KEYS[1] — the group; KEYS[2] — the prefix's pauses; KEYS[3] (optional) — the deadlines of its line,
   * as for `acquire`. ARGV: holder, TTL ms, cap (-1 — no cap), group name. Like `acquire`, but does not
   * touch a slot the holder ALREADY holds: the reservation is shorter than the working TTL, and extending
   * with it would shorten the slot of work in progress. Reply as for `acquire` (2 — already held, TTL
   * unchanged).
   */
  reserve: `${PRELUDE}
local key = KEYS[1]
prune(key)
if redis.call('ZSCORE', key, ARGV[1]) then
  return {2, -1}
end
local paused = pauseOf(KEYS[2], ARGV[4])
if paused then
  return {3, pauseRetry(paused)}
end
local limit = tonumber(ARGV[3])
if limit >= 0 and redis.call('ZCARD', key) + lineLoad(KEYS[3]) >= limit then
  return {0, retryAfter(key, limit)}
end
redis.call('ZADD', key, now + tonumber(ARGV[2]), ARGV[1])
expireByLatest(key)
return {1, -1}
`,
  /**
   * KEYS — groups (n ≥ 1), the prefix's pauses, optionally followed by the n deadline keys of their lines
   * (as for `acquire`). ARGV: holder, TTL ms, caps per group in the same order (-1 — no cap), then the
   * group names in the same order. All or nothing: ALL groups are checked first, and only if none is
   * paused or has hit its cap is the slot taken (or extended) in all of them. On a refusal nothing
   * changes — not even the TTL of slots the holder already holds.
   * Reply `{status, retryAfterMs, codes}`: status 1 — all taken, 0 — refused;
   * retryAfterMs on refusal is the MAXIMUM over the refusing groups (all of them
   * must free up), -1 — at least one is closed or paused without an end; codes per group: 1 — free,
   * 2 — already held, 0 — cap, 3 — paused.
   */
  acquireMany: `${PRELUDE}
local holder = ARGV[1]
local deadline = now + tonumber(ARGV[2])
local codes = {}
local blocked = false
local wait = 0
local closed = false
local n = (#ARGV - 2) / 2
local pauses = KEYS[n + 1]
local lined = #KEYS == 2 * n + 1
local function refuse(i, code, after)
  codes[i] = code
  blocked = true
  if after < 0 then
    closed = true
  elseif after > wait then
    wait = after
  end
end
for i = 1, n do
  local key = KEYS[i]
  prune(key)
  local limit = tonumber(ARGV[2 + i])
  local deadlines = nil
  if lined then
    deadlines = KEYS[n + 1 + i]
  end
  local paused = pauseOf(pauses, ARGV[2 + n + i])
  if redis.call('ZSCORE', key, holder) then
    codes[i] = 2
  elseif paused then
    refuse(i, 3, pauseRetry(paused))
  elseif limit >= 0 and redis.call('ZCARD', key) + lineLoad(deadlines) >= limit then
    refuse(i, 0, retryAfter(key, limit))
  else
    codes[i] = 1
  end
end
if blocked then
  if closed then
    return {0, -1, codes}
  end
  return {0, wait, codes}
end
for i = 1, n do
  redis.call('ZADD', KEYS[i], deadline, holder)
  expireByLatest(KEYS[i])
end
return {1, -1, codes}
`,
  /**
   * KEYS[1] — the group. ARGV: holder, TTL ms. Extends ONLY a live slot
   * (`XX`): extending after a release or expiry would take the slot again past the
   * cap. Reply: 1 — extended, 0 — no slot.
   */
  heartbeat: `${PRELUDE}
local key = KEYS[1]
prune(key)
if not redis.call('ZSCORE', key, ARGV[1]) then
  return 0
end
redis.call('ZADD', key, 'XX', now + tonumber(ARGV[2]), ARGV[1])
expireByLatest(key)
return 1
`,
  /**
   * Acquire with a wait queue. KEYS: the group, the waiter queue (ZSET, score —
   * arrival time), waiter registration deadlines (ZSET, score — deadline), the prefix's pauses,
   * optionally the deadlines of the group's line (its live entries go first, as for `acquire`).
   * ARGV: holder, slot TTL ms, cap (-1 — no cap), waiter registration
   * TTL ms, the group channel, the group name. A paused group keeps the waiter registered (in its place)
   * and refuses with code 3: the waiter waits on, and `resume` wakes the head.
   *
   * Free slots go to waiters IN ORDER of arrival: a holder takes a
   * slot only if its place in the queue is less than the number of free slots. A waiter
   * whose registration expired (the process died without getting a slot) is removed first
   * thing — otherwise it would hold the queue forever. The one that took a slot wakes the next
   * waiters by the number of remaining free slots: several releases at once each wake
   * the FIRST waiter, and without the chain the others would wait for the re-check. Reply
   * `{code, retryAfterMs, place}` — codes as for `acquire`.
   */
  acquireQueued: `${PRELUDE}
local key, queue, deadlines = KEYS[1], KEYS[2], KEYS[3]
local holder = ARGV[1]
prune(key)
local dead = redis.call('ZRANGEBYSCORE', deadlines, '-inf', now)
for _, member in ipairs(dead) do
  redis.call('ZREM', queue, member)
end
redis.call('ZREMRANGEBYSCORE', deadlines, '-inf', now)
local deadline = now + tonumber(ARGV[2])
local function leave()
  redis.call('ZREM', queue, holder)
  redis.call('ZREM', deadlines, holder)
end
if redis.call('ZSCORE', key, holder) then
  redis.call('ZADD', key, deadline, holder)
  expireByLatest(key)
  leave()
  return {2, -1, 0}
end
local limit = tonumber(ARGV[3])
redis.call('ZADD', queue, 'NX', now, holder)
redis.call('ZADD', deadlines, now + tonumber(ARGV[4]), holder)
local rank = redis.call('ZRANK', queue, holder)
local paused = pauseOf(KEYS[4], ARGV[6])
if paused then
  expireByLatest(deadlines)
  redis.call('PEXPIRE', queue, math.max(1, redis.call('PTTL', deadlines)))
  return {3, pauseRetry(paused), rank}
end
local free = rank + 1
local load = lineLoad(KEYS[5])
if limit >= 0 then
  free = limit - redis.call('ZCARD', key) - load
end
if rank < free then
  redis.call('ZADD', key, deadline, holder)
  expireByLatest(key)
  leave()
  if limit >= 0 then
    local remaining = limit - redis.call('ZCARD', key) - load
    if remaining > 0 then
      for _, waiter in ipairs(redis.call('ZRANGE', queue, 0, remaining - 1)) do
        redis.call('PUBLISH', ARGV[5], waiter)
      end
    end
  end
  expireByLatest(deadlines)
  redis.call('PEXPIRE', queue, math.max(1, redis.call('PTTL', deadlines)))
  return {1, -1, 0}
end
expireByLatest(deadlines)
redis.call('PEXPIRE', queue, math.max(1, redis.call('PTTL', deadlines)))
return {0, retryAfter(key, limit), rank}
`,
  /**
   * KEYS: the group, the waiter queue, waiter registration deadlines, the prefix's pauses. ARGV:
   * holder, the group channel, the group name. Release the slot and, if it existed and the group is not
   * paused, wake the FIRST LIVE waiter (publishing its name): one slot freed up —
   * one waiter wakes, not all at once. Waiters with an expired registration
   * (the process died without removing itself) are removed before choosing: otherwise the wake-up would go
   * to a dead one, and the live next one would wait for the re-check.
   * Reply: 1 — the slot existed, 0 — it did not.
   */
  releaseNotify: `${PRELUDE}
local removed = redis.call('ZREM', KEYS[1], ARGV[1])
if removed == 1 and not pauseOf(KEYS[4], ARGV[3]) then
  for _, member in ipairs(redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', now)) do
    redis.call('ZREM', KEYS[2], member)
  end
  redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now)
  local head = redis.call('ZRANGE', KEYS[2], 0, 0)
  if head[1] then
    redis.call('PUBLISH', ARGV[2], head[1])
  end
end
return removed
`,
  /**
   * Leave the queue (timeout, cancellation). KEYS: the group, the waiter queue, registration deadlines,
   * the prefix's pauses, optionally the deadlines of the group's line (as for `acquire`). ARGV: holder,
   * cap (-1 — no cap), the group channel, the group name. The waiter is removed, then expired
   * registrations; if the group is not paused and slots are free, the waiters now
   * entitled to them (the first `free` of the queue) are woken: a release publishes to the head only, and
   * a head that leaves right after it would otherwise take the wake-up with it, leaving the next waiter to
   * its poll. Reply: 1.
   */
  leaveQueue: `${PRELUDE}
local key, queue, deadlines = KEYS[1], KEYS[2], KEYS[3]
redis.call('ZREM', queue, ARGV[1])
redis.call('ZREM', deadlines, ARGV[1])
for _, member in ipairs(redis.call('ZRANGEBYSCORE', deadlines, '-inf', now)) do
  redis.call('ZREM', queue, member)
end
redis.call('ZREMRANGEBYSCORE', deadlines, '-inf', now)
local limit = tonumber(ARGV[2])
if limit >= 0 and not pauseOf(KEYS[4], ARGV[4]) then
  prune(key)
  local free = limit - redis.call('ZCARD', key) - lineLoad(KEYS[5])
  if free > 0 then
    for _, waiter in ipairs(redis.call('ZRANGE', queue, 0, free - 1)) do
      redis.call('PUBLISH', ARGV[3], waiter)
    end
  end
end
return 1
`,
  /**
   * Pause a group. KEYS: the prefix's pauses (score — when the pause ends, 0 — never by itself), their
   * starts (score — when the pause began). ARGV: group name, duration ms (0 — no end). A group that is
   * already paused keeps its start and gets the new end. A pause whose end has passed but that nobody
   * removed yet is replaced by a new one (a new start). Reply `{since, until, ended}` (until 0 — no end;
   * ended 1 — an ended pause was replaced, so the caller reports its end before the new pause).
   */
  pause: `${PRELUDE}
local live = pauseOf(KEYS[1], ARGV[1])
local ended = 0
if not live and redis.call('ZSCORE', KEYS[1], ARGV[1]) then
  ended = 1
end
local ends = 0
if tonumber(ARGV[2]) > 0 then
  ends = now + tonumber(ARGV[2])
end
redis.call('ZADD', KEYS[1], ends, ARGV[1])
if live then
  redis.call('ZADD', KEYS[2], 'NX', now, ARGV[1])
else
  redis.call('ZADD', KEYS[2], now, ARGV[1])
end
return {redis.call('ZSCORE', KEYS[2], ARGV[1]), ends, ended}
`,
  /**
   * Resume a group, without a line hand-off (a `GroupConcurrency` without `line`). KEYS: the pauses, their
   * starts, the waiter queue, waiter registration deadlines. ARGV: group name, the group channel. Removes
   * the pause and, if there was one (live, or over by time and not removed yet: nobody has woken anyone
   * since it ended), wakes the first live waiter of `acquireWaiting` (the taker wakes the next ones by the
   * free slots). Reply: 1 — the group was paused, 2 — its pause had ended by itself (the caller reports
   * that end), 0 — it was not paused.
   */
  resume: `${PRELUDE}
local live = pauseOf(KEYS[1], ARGV[1])
local was = 0
if live then
  was = 1
elseif redis.call('ZSCORE', KEYS[1], ARGV[1]) then
  was = 2
end
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
if was == 0 then
  return 0
end
for _, member in ipairs(redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', now)) do
  redis.call('ZREM', KEYS[3], member)
end
redis.call('ZREMRANGEBYSCORE', KEYS[4], '-inf', now)
local head = redis.call('ZRANGE', KEYS[3], 0, 0)
if head[1] then
  redis.call('PUBLISH', ARGV[2], head[1])
end
return was
`,
  /**
   * KEYS: the pauses, their starts. ARGV: group name. The group's live pause as `{since, until}` (until 0 —
   * no end), or an empty reply. Changes nothing: a pause that is over is removed by `pauses`.
   */
  pauseState: `${PRELUDE}
local live = pauseOf(KEYS[1], ARGV[1])
if not live then
  return {}
end
return {redis.call('ZSCORE', KEYS[2], ARGV[1]) or now, live}
`,
  /**
   * KEYS: the pauses, their starts. ARGV: '1' — list every live pause, '0' — totals only. Removes up to
   * `PAUSE_PRUNE_BATCH` pauses whose end has passed (and reports them, so each end is reported once).
   * Reply `{ended names, live count, age of the oldest live pause ms (-1 — none), list}`, the list flat:
   * name, since, until (0 — no end).
   */
  pauses: `${PRELUDE}
local ended = redis.call('ZRANGEBYSCORE', KEYS[1], '(0', now, 'LIMIT', 0, ${LINE_DEFAULTS.PAUSE_PRUNE_BATCH})
for _, name in ipairs(ended) do
  redis.call('ZREM', KEYS[1], name)
  redis.call('ZREM', KEYS[2], name)
end
local age = -1
local oldest = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
if oldest[2] then
  age = math.max(0, now - tonumber(oldest[2]))
end
local list = {}
if ARGV[1] == '1' then
  local items = redis.call('ZRANGE', KEYS[1], 0, -1, 'WITHSCORES')
  for i = 1, #items, 2 do
    list[#list + 1] = items[i]
    list[#list + 1] = redis.call('ZSCORE', KEYS[2], items[i]) or now
    list[#list + 1] = items[i + 1]
  end
end
return {ended, redis.call('ZCARD', KEYS[1]), age, list}
`,
  /** KEYS[1] — the group. The number of live holders. */
  count: `${PRELUDE}
local key = KEYS[1]
prune(key)
return redis.call('ZCARD', key)
`,
  /**
   * KEYS[1] — the group. Live holders as a flat list
   * `{holder, remaining ms, ...}` by ascending deadline.
   */
  holders: `${PRELUDE}
local key = KEYS[1]
prune(key)
local items = redis.call('ZRANGE', key, 0, -1, 'WITHSCORES')
local reply = {}
for i = 1, #items, 2 do
  reply[#reply + 1] = items[i]
  reply[#reply + 1] = math.max(1, tonumber(items[i + 1]) - now)
end
return reply
`,
  /** KEYS[1] — the group. Remove all holders; the reply is how many were LIVE. */
  clear: `${PRELUDE}
local key = KEYS[1]
prune(key)
local live = redis.call('ZCARD', key)
redis.call('DEL', key)
return live
`,
} as const;

/**
 * Reply codes of the acquire scripts. The values are compared in the package code, so they
 * live here rather than as literals in place.
 */
export const SCRIPT_REPLY = {
  limit: 0,
  acquired: 1,
  held: 2,
  /** retryAfterMs: will not free up by TTL (the group is closed) or not applicable. */
  never: -1,
  /** The group is paused: no new slot by any path until it is resumed (or its pause ends). */
  paused: 3,
  /** `claim` with an entry: the line is at its `maxLineLength`, the caller did not enter it. */
  full: 4,
  /** `acquireMany` status: refused / all taken. */
  manyBlocked: 0,
  manyAcquired: 1,
} as const;
