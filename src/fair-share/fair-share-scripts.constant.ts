import { FAIR_SHARE_PRELUDE as PRELUDE } from './fair-share-prelude.constant';

/**
 * Scripts of the shared pool with a fair share per group. Time is the server `TIME`.
 * Keys: the pool (ZSET of holders, member — `<group length>:<group><holder>`,
 * score — deadline), waiting groups (ZSET group → wait deadline), weights
 * (HASH group → weight). All come from `KEYS`: in Redis Cluster the prefix has a hash tag.
 *
 * A group's share is `max(1, ⌊cap · weight / Σ weights of active⌋)`; active are those
 * that have holders and those that recently hit the cap (waiting). A group takes a slot
 * if the pool is not full AND it is below its share — or none of the WAITING ones is below theirs
 * (free capacity does not sit idle: one group may take the whole pool while others do not
 * need it). There is no preemption: a group above its share gives slots back as work finishes.
 *
 * A waiting group stays waiting after a grant until it holds its share (or its demand, `pending`,
 * is met, or the wait TTL runs out): leaving at the first grant let a larger group fill the pool
 * right behind it, and a group of share 8 ended with 1.
 */

export const FAIR_SHARE_SCRIPTS = {
  /**
   * ARGV: group, holder, TTL ms, pool cap, group weight, wait TTL ms, pending (the group's jobs
   * waiting for a slot, this one included; -1 — not known).
   * Reply `{code, retryAfterMs, share, holds}`: 1 — taken, 2 — already held
   * (extended), 0 — refused; retryAfterMs with 0 is when the refusal's reason can end without
   * other activity, otherwise -1. A full pool: when enough holders expire by TTL for a free slot.
   * A pool with room, refused by the share of waiting groups: when the last blocking group's wait
   * runs out, or earlier, when enough of the group's own holders expire to put it below its share.
   */
  acquire: `${PRELUDE}
local group, holder = ARGV[1], ARGV[2]
local ttl, limit, weight, waitTtl = tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[5]), tonumber(ARGV[6])
local pending = tonumber(ARGV[7])
redis.call('HSET', weights, group, weight)
local own = member(group, holder)
local deadline = now + ttl
local function settle()
  local left = math.max(pexpireByLatest(pool), pexpireByLatest(waiting))
  redis.call('PEXPIRE', weights, math.max(1, left))
end
local members = redis.call('ZRANGE', pool, 0, -1)
local held = {}
for _, m in ipairs(members) do
  local g = groupOf(m)
  held[g] = (held[g] or 0) + 1
end
local active = { [group] = true }
for g in pairs(held) do
  active[g] = true
end
local waiters = redis.call('ZRANGE', waiting, 0, -1)
for _, g in ipairs(waiters) do
  active[g] = true
end
local function weightOf(g)
  return tonumber(redis.call('HGET', weights, g)) or 1
end
local sum = 0
for g in pairs(active) do
  sum = sum + weightOf(g)
end
local function share(g)
  return math.max(1, math.floor(limit * weightOf(g) / sum))
end
local mine = held[group] or 0
-- Already held — an extension; the share is computed the same way as for a new acquire.
if redis.call('ZSCORE', pool, own) then
  redis.call('ZADD', pool, deadline, own)
  settle()
  return {2, -1, share(group), mine}
end
local allowed = #members < limit
if allowed and mine >= share(group) then
  for _, g in ipairs(waiters) do
    if g ~= group and (held[g] or 0) < share(g) then
      allowed = false
      break
    end
  end
end
if allowed then
  redis.call('ZADD', pool, deadline, own)
  -- Still below its share with more work: it keeps its place among the waiting (not extended), and a
  -- group that says it has more jobs (pending > 1) becomes waiting even if it was never refused.
  if mine + 1 >= share(group) or pending == 1 then
    redis.call('ZREM', waiting, group)
  elseif pending and pending > 1 then
    redis.call('ZADD', waiting, now + waitTtl, group)
  end
  settle()
  return {1, -1, share(group), mine + 1}
end
redis.call('ZADD', waiting, now + waitTtl, group)
settle()
local wait = -1
if #members >= limit then
  local item = redis.call('ZRANGE', pool, #members - limit, #members - limit, 'WITHSCORES')
  wait = math.max(1, tonumber(item[2]) - now)
else
  -- Room in the pool: refused because a waiting group is below its share.
  for _, g in ipairs(waiters) do
    if g ~= group and (held[g] or 0) < share(g) then
      wait = math.max(wait, tonumber(redis.call('ZSCORE', waiting, g)) - now)
    end
  end
  local over = mine - share(group) + 1
  local items = redis.call('ZRANGE', pool, 0, -1, 'WITHSCORES')
  for i = 1, #items, 2 do
    if groupOf(items[i]) == group then
      over = over - 1
      if over == 0 then
        wait = math.min(wait, tonumber(items[i + 1]) - now)
        break
      end
    end
  end
  wait = math.max(1, wait)
end
return {0, wait, share(group), mine}
`,
  /** ARGV: group, holder, TTL ms. Extend a LIVE slot; reply 1 — extended, 0 — there is none (expired, released). */
  heartbeat: `${PRELUDE}
local own = member(ARGV[1], ARGV[2])
if not redis.call('ZSCORE', pool, own) then
  return 0
end
redis.call('ZADD', pool, now + tonumber(ARGV[3]), own)
local left = math.max(pexpireByLatest(pool), pexpireByLatest(waiting))
redis.call('PEXPIRE', weights, math.max(1, left))
return 1
`,
  /** ARGV: group, holder. Release the slot; reply 1 — it existed, 0 — it did not. */
  release: `${PRELUDE}
return redis.call('ZREM', pool, member(ARGV[1], ARGV[2]))
`,
  /** Pool holders as a flat list `{group, holder, remaining ms, ...}` by ascending deadline. */
  holders: `${PRELUDE}
local items = redis.call('ZRANGE', pool, 0, -1, 'WITHSCORES')
local reply = {}
for i = 1, #items, 2 do
  local g, h = groupOf(items[i])
  reply[#reply + 1] = g
  reply[#reply + 1] = h
  reply[#reply + 1] = math.max(1, tonumber(items[i + 1]) - now)
end
return reply
`,
} as const;
