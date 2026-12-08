import { LINE_DEFAULTS } from './line-defaults.constant';
import { PRELUDE } from './scripts.constant';

/**
 * The shared Lua of the parking scripts, after the group prelude (`now`, `prune`, `expireByLatest`,
 * `retryAfter`). KEYS[1] is always the line index of the prefix; every group then takes four keys in a
 * row: its holders, its line (score = sequence), the entry deadlines (score = Redis time), the line
 * metadata (`t:<holder>` ticket, `w:<holder>` last wake, `__seq`, `__limit`). Every key comes from
 * `KEYS`: the scripts build no key names, so they work on Redis Cluster (one slot through the prefix
 * hash tag) and on servers that refuse undeclared keys.
 *
 * - The sequence is `max(last + 1, now · 1000)`: strictly increasing within a group, and still
 *   increasing after the metadata key expired with an empty line, so an `unpark` guarded by an old
 *   sequence can never match a newer entry of the same holder. It also dates the entry: the head's age
 *   is `now − seq / 1000`. Exact in a double until the year 2255.
 * - `handOff` is the only place that decides who is woken: the first `free` entries of the line
 *   (`free = limit − live holders`), each at most once per `retryMs` (the `w:` stamp), and a woken entry
 *   gets at most `windowMs` to take its slot (its deadline is capped). It never touches the holders:
 *   the woken job takes its slot through the claim, with the same `ZCARD < limit` check as `acquire`.
 * - `settle` keeps the line keys and the group's index entry alive until the latest entry deadline; an
 *   empty line deletes its keys and leaves the index.
 */
export const LINE_PRELUDE = `${PRELUDE}
local IDX = KEYS[1]
local expiredEntries = 0
local function lineOf(offset, name)
  return { h = KEYS[offset], l = KEYS[offset + 1], ld = KEYS[offset + 2], lm = KEYS[offset + 3], name = name }
end
local function asScore(value)
  return string.format('%.0f', value)
end
local function dropEntry(g, member)
  redis.call('ZREM', g.l, member)
  redis.call('ZREM', g.ld, member)
  redis.call('HDEL', g.lm, 't:' .. member, 'w:' .. member)
end
local function pruneLine(g)
  local dead = redis.call('ZRANGEBYSCORE', g.ld, '-inf', now, 'LIMIT', 0, ${LINE_DEFAULTS.PRUNE_BATCH})
  for _, member in ipairs(dead) do
    dropEntry(g, member)
  end
  expiredEntries = expiredEntries + #dead
end
local function nextSeq(g)
  local last = tonumber(redis.call('HGET', g.lm, '__seq') or '0')
  local seq = math.max(last + 1, now * 1000)
  redis.call('HSET', g.lm, '__seq', asScore(seq))
  return seq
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
  local entries = redis.call('ZRANGE', g.l, 0, free - 1, 'WITHSCORES')
  local cap = now + windowMs
  for i = 1, #entries, 2 do
    local member = entries[i]
    local stamp = redis.call('HGET', g.lm, 'w:' .. member)
    if not stamp or now - tonumber(stamp) >= retryMs then
      redis.call('HSET', g.lm, 'w:' .. member, now)
      local deadline = redis.call('ZSCORE', g.ld, member)
      if not deadline or tonumber(deadline) > cap then
        redis.call('ZADD', g.ld, cap, member)
      end
      woke[#woke + 1] = member
      woke[#woke + 1] = redis.call('HGET', g.lm, 't:' .. member) or ''
      woke[#woke + 1] = entries[i + 1]
    end
  end
  return woke
end
-- Keeps the line keys and the index entry alive as long as the latest entry deadline. An empty line deletes
-- its keys and leaves the index at once. Expiries are only ever extended, and only by a call that set a
-- deadline (the second argument): a deadline that moved down leaves the keys alive a little longer, still bounded by
-- the deadline they were set to. Index members whose deadline passed are pruned by the scripts that read
-- the index (indexPage); the index itself expires with its latest line.
local function settle(g, deadline)
  if redis.call('ZCARD', g.l) == 0 then
    redis.call('DEL', g.l, g.ld, g.lm)
    redis.call('ZREM', IDX, g.name)
    return
  end
  if deadline then
    local ttl = math.max(1, deadline - now)
    if redis.call('PTTL', g.l) < ttl then
      redis.call('PEXPIRE', g.l, ttl)
      redis.call('PEXPIRE', g.ld, ttl)
      redis.call('PEXPIRE', g.lm, ttl)
      redis.call('ZADD', IDX, deadline, g.name)
      if redis.call('PTTL', IDX) < ttl then
        redis.call('PEXPIRE', IDX, ttl)
      end
    end
  end
end
`;
