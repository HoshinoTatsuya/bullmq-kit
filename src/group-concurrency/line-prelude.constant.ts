import { LINE_DEFAULTS } from './line-defaults.constant';
import { PRELUDE } from './scripts.constant';

/**
 * The shared Lua of the parking scripts, after the group prelude (`now`, `prune`, `expireByLatest`,
 * `retryAfter`). KEYS[1..4] are the prefix-wide keys: the line index (score — the latest deadline of a
 * group's line), the ticket map (hash, ticket → the group whose line holds it), the ticket deadlines
 * (score — the deadline of that entry) and the heads (score — the sequence of the group's first entry, so
 * the lowest score is the oldest head of the prefix; `settle` keeps it, see `lineSummary`). Every group
 * then takes four keys in a row: its holders, its line
 * (score = sequence), the entry deadlines (score = Redis time), the line metadata (`t:<holder>` ticket,
 * `k:<ticket>` holder, `w:<holder>` wake stamp, `__seq`, `__limit`, `__gen`). Every key comes from
 * `KEYS`: the scripts build no key names, so they work on Redis Cluster (one slot through the prefix
 * hash tag) and on servers that refuse undeclared keys.
 *
 * - The sequence is `max(last + 1, now · 1000)`: strictly increasing within a group, also across an
 *   emptied line (the floor outlives the line, see `settle`) and after the floor expired (the clock has
 *   passed it by then), so an `unpark` guarded by an old sequence can never match a newer entry of the
 *   same holder. It also dates the entry: the head's age
 *   is `now − seq / 1000`. Exact in a double until the year 2255.
 * - An entry is the JOB's (its ticket), not the holder string's: `k:<ticket>` finds it when the job comes
 *   back under another holder, and the ticket map finds it when the job comes back in another group.
 * - `handOff` is the only place that decides who is woken: the first `free` live entries of the line
 *   (`free = limit − live holders`). The woken entries RESERVE the free slots: a caller that is not one of
 *   them is refused (`claim` admits by place in the line, `acquire` counts the live entries). The wake
 *   stamp `w:` is `notBefore:gen:mode:intervalMs`: the entry is not woken again before `notBefore`; `gen`
 *   is unique per wake, so a late answer to an older wake changes nothing; `mode` 0 — a wake was sent
 *   and nothing confirmed it, 1 — the job was seen on its way (a promote, a state check), 2 — the job
 *   took a slot of another group (not renewed, see `away`). An unconfirmed entry is woken again after
 *   `retryMs`; a confirmed one is only checked, after an interval that doubles up to `windowMs / 2`.
 *   A woken entry's deadline is capped to `windowMs` from the wake, and a confirmation renews it.
 * - `settle` keeps the line keys and the group's index entry alive until the latest entry deadline; an
 *   empty line deletes its keys and leaves the index, keeping only the sequence floor (`__seq`) for
 *   `SEQ_FLOOR_MS` past it, so an empty line that refills at once never reuses a sequence. Every script also removes a batch of index members
 *   and ticket records whose deadline passed (`prunePrefix`): that cleanup does not depend on a sweeper.
 */
export const LINE_PRELUDE = `${PRELUDE}
local IDX, LT, LTD, LHEAD = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local expiredEntries = 0
local function lineOf(offset, name)
  return { h = KEYS[offset], l = KEYS[offset + 1], ld = KEYS[offset + 2], lm = KEYS[offset + 3], name = name }
end
local function asScore(value)
  return string.format('%.0f', value)
end
local function setDeadline(g, member, deadline)
  redis.call('ZADD', g.ld, asScore(deadline), member)
  local ticket = redis.call('HGET', g.lm, 't:' .. member)
  if ticket and redis.call('HGET', LT, ticket) == g.name then
    redis.call('ZADD', LTD, asScore(deadline), ticket)
  end
end
local function dropEntry(g, member)
  local ticket = redis.call('HGET', g.lm, 't:' .. member)
  redis.call('ZREM', g.l, member)
  redis.call('ZREM', g.ld, member)
  redis.call('HDEL', g.lm, 't:' .. member, 'w:' .. member)
  if ticket then
    if redis.call('HGET', g.lm, 'k:' .. ticket) == member then
      redis.call('HDEL', g.lm, 'k:' .. ticket)
    end
    if redis.call('HGET', LT, ticket) == g.name then
      redis.call('HDEL', LT, ticket)
      redis.call('ZREM', LTD, ticket)
    end
  end
end
local function pruneLine(g)
  local dead = redis.call('ZRANGEBYSCORE', g.ld, '-inf', now, 'LIMIT', 0, ${LINE_DEFAULTS.PRUNE_BATCH})
  for _, member in ipairs(dead) do
    dropEntry(g, member)
  end
  expiredEntries = expiredEntries + #dead
end
local function prunePrefix()
  for _, name in ipairs(redis.call('ZRANGEBYSCORE', IDX, '-inf', now, 'LIMIT', 0, ${LINE_DEFAULTS.PREFIX_PRUNE_BATCH})) do
    redis.call('ZREM', IDX, name)
    redis.call('ZREM', LHEAD, name)
  end
  for _, ticket in ipairs(redis.call('ZRANGEBYSCORE', LTD, '-inf', now, 'LIMIT', 0, ${LINE_DEFAULTS.PREFIX_PRUNE_BATCH})) do
    redis.call('ZREM', LTD, ticket)
    redis.call('HDEL', LT, ticket)
  end
end
local function nextSeq(g)
  local last = tonumber(redis.call('HGET', g.lm, '__seq') or '0')
  local seq = math.max(last + 1, now * 1000)
  redis.call('HSET', g.lm, '__seq', asScore(seq))
  return seq
end
local function readStamp(g, member)
  local raw = redis.call('HGET', g.lm, 'w:' .. member)
  if not raw then
    return nil, nil, nil, nil
  end
  local notBefore, mode, interval = string.match(raw, '^(%d+):%d+:(%d):(%d+)$')
  return tonumber(notBefore), mode, tonumber(interval), raw
end
local function writeStamp(g, member, interval, mode)
  local gen = redis.call('HINCRBY', g.lm, '__gen', 1)
  local raw = asScore(now + interval) .. ':' .. gen .. ':' .. mode .. ':' .. asScore(interval)
  redis.call('HSET', g.lm, 'w:' .. member, raw)
  return raw
end
local function handOff(g, limit, retryMs, windowMs)
  local woke = {}
  local length = redis.call('ZCARD', g.l)
  if length == 0 then
    return woke
  end
  local free = length
  if limit >= 0 then
    free = limit - redis.call('ZCARD', g.h)
  end
  free = math.min(free, length, ${LINE_DEFAULTS.WAKE_BATCH})
  if free <= 0 then
    return woke
  end
  local cap = now + windowMs
  local ceiling = math.max(retryMs, math.floor(windowMs / 2))
  local start, live, rounds = 0, 0, 0
  while live < free and rounds < 4 do
    rounds = rounds + 1
    local entries = redis.call('ZRANGE', g.l, start, start + free - live - 1, 'WITHSCORES')
    if #entries == 0 then
      break
    end
    local dropped = 0
    for i = 1, #entries, 2 do
      local member = entries[i]
      local deadline = redis.call('ZSCORE', g.ld, member)
      if deadline and tonumber(deadline) <= now then
        -- Expired (more than one prune batch at once): never woken, removed here.
        dropEntry(g, member)
        expiredEntries = expiredEntries + 1
        dropped = dropped + 1
      else
        live = live + 1
        local notBefore, mode, interval = readStamp(g, member)
        if not notBefore or now >= notBefore then
          if not deadline or tonumber(deadline) > cap then
            setDeadline(g, member, cap)
            deadline = cap
          end
          local after = retryMs
          if mode == '1' or mode == '2' then
            after = math.min(ceiling, math.max(retryMs, (interval or retryMs) * 2))
          else
            mode = '0'
          end
          local stamp = writeStamp(g, member, after, mode)
          woke[#woke + 1] = member
          woke[#woke + 1] = redis.call('HGET', g.lm, 't:' .. member) or ''
          woke[#woke + 1] = entries[i + 1]
          woke[#woke + 1] = stamp
        end
      end
    end
    start = start + #entries / 2 - dropped
  end
  return woke
end
-- Keeps the line keys and the index entry alive as long as the latest entry deadline, and the group's head in
-- the heads index current (every script that changes a line ends here). An empty line deletes its keys and
-- leaves both indexes at once. Expiries are only ever extended, and only by a call that set a
-- deadline (the second argument): a deadline that moved down leaves the keys alive a little longer, still
-- bounded by the deadline they were set to. Every call removes a batch of the prefix's expired index
-- members and ticket records.
local function settle(g, deadline)
  prunePrefix()
  local head = redis.call('ZRANGE', g.l, 0, 0, 'WITHSCORES')
  if not head[2] then
    redis.call('DEL', g.l, g.ld)
    redis.call('ZREM', IDX, g.name)
    redis.call('ZREM', LHEAD, g.name)
    -- The metadata keeps only the sequence floor, until the server clock has passed it: a new entry of the
    -- same holder in the same millisecond would otherwise get the very sequence of the entry just removed,
    -- and a late unpark guarded by the old one would remove it.
    local last = redis.call('HGET', g.lm, '__seq')
    if last then
      redis.call('DEL', g.lm)
      redis.call('HSET', g.lm, '__seq', last)
      redis.call('PEXPIRE', g.lm, math.max(${LINE_DEFAULTS.SEQ_FLOOR_MS}, math.floor(tonumber(last) / 1000) - now + ${LINE_DEFAULTS.SEQ_FLOOR_MS}))
    else
      redis.call('DEL', g.lm)
    end
    return
  end
  redis.call('ZADD', LHEAD, head[2], g.name)
  if deadline then
    local ttl = math.max(1, deadline - now)
    if redis.call('PTTL', g.l) < ttl then
      redis.call('PEXPIRE', g.l, ttl)
      redis.call('PEXPIRE', g.ld, ttl)
      redis.call('PEXPIRE', g.lm, ttl)
      redis.call('ZADD', IDX, asScore(deadline), g.name)
    end
    for _, key in ipairs({ IDX, LT, LTD, LHEAD }) do
      if redis.call('PTTL', key) < ttl then
        redis.call('PEXPIRE', key, ttl)
      end
    end
  end
end
-- The member of a ticket in this group's line, if the entry is that ticket's.
local function memberOf(g, ticket)
  local member = redis.call('HGET', g.lm, 'k:' .. ticket)
  if member and redis.call('HGET', g.lm, 't:' .. member) == ticket then
    return member
  end
  return nil
end
`;
