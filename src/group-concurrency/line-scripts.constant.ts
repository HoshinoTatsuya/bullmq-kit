import { LINE_PRELUDE } from './line-prelude.constant';

/**
 * Parking scripts: a per-group FIFO line of jobs that hit the limit, next to the group's holders.
 * Layout of KEYS and the shared functions: `LINE_PRELUDE`. A woken entry is returned as three flat
 * items `holder, ticket, sequence`; the client wakes it (for BullMQ: promotes the delayed job) and, if
 * the job turned out to be gone, removes the entry with `unpark` guarded by that sequence.
 */
export const LINE_SCRIPTS = {
  /**
   * The FIFO-aware take. KEYS: index, holders, line, deadlines, metadata. ARGV: holder, slot TTL ms,
   * limit (-1 — none), retry ms, claim window ms, group name, ticket, entry TTL ms (ticket empty — do
   * not enter the line on a refusal).
   *
   * A holder takes a slot iff it already holds one (`held`, extended) or its place in the line is below
   * the number of free slots; a caller that is not in the line counts as standing at its end, so it never
   * overtakes a parked job. Admitted: the entry leaves the line and the next entitled entries are woken
   * (several slots may be free). Refused with a ticket: the caller ENTERS the line here, at the moment of
   * the refusal, keeping its sequence if it is already there (a job woken by its safety delay and
   * refused again keeps its place). Entering before the job is made wakeable (BullMQ: before
   * `moveToDelayed`) is safe: a wake that comes too early finds the job still running and leaves the entry
   * in place, and `park` re-checks capacity afterwards. Entering after it would leave a job that dies in
   * between delayed with no entry, which only its safety delay brings back. Reply `{code, retryAfterMs,
   * position, sequence, expired, woke}`: codes as for `acquire`; `position` — the caller's place
   * (0-based) on a refusal, otherwise -1; `sequence` — its entry's order key, '' if it has none.
   */
  claim: `${LINE_PRELUDE}
local g = lineOf(2, ARGV[6])
local holder = ARGV[1]
local limit = tonumber(ARGV[3])
local lined = redis.call('EXISTS', g.l) == 1
prune(g.h)
pruneLine(g)
if lined then
  redis.call('HSET', g.lm, '__limit', limit)
end
local code, after, position, seq, entered = 1, -1, -1, '', nil
if redis.call('ZSCORE', g.h, holder) then
  redis.call('ZADD', g.h, now + tonumber(ARGV[2]), holder)
  expireByLatest(g.h)
  code = 2
else
  local rank = redis.call('ZRANK', g.l, holder)
  if not rank then
    rank = redis.call('ZCARD', g.l)
  end
  local free = rank + 1
  if limit >= 0 then
    free = limit - redis.call('ZCARD', g.h)
  end
  if rank < free then
    redis.call('ZADD', g.h, now + tonumber(ARGV[2]), holder)
    expireByLatest(g.h)
  else
    code, after, position = 0, retryAfter(g.h, limit), rank
    if ARGV[7] ~= '' then
      local score = redis.call('ZSCORE', g.l, holder)
      if score then
        seq = asScore(tonumber(score))
      else
        seq = asScore(nextSeq(g))
        redis.call('ZADD', g.l, seq, holder)
      end
      entered = now + tonumber(ARGV[8])
      redis.call('ZADD', g.ld, entered, holder)
      redis.call('HSET', g.lm, 't:' .. holder, ARGV[7], '__limit', limit)
      lined = true
    end
  end
end
local woke = {}
if lined then
  if code ~= 0 then
    dropEntry(g, holder)
  end
  woke = handOff(g, limit, tonumber(ARGV[4]), tonumber(ARGV[5]))
  settle(g, entered)
end
return {code, after, position, seq, expiredEntries, woke}
`,
  /**
   * Confirm a parked entry once its job can be woken (BullMQ: after `moveToDelayed`). KEYS as for
   * `claim`. ARGV: holder, sequence (from the refused claim), limit, entry TTL ms (safety delay + claim
   * window), retry ms, claim window ms, group name.
   *
   * Only the entry of that sequence is confirmed. If it is gone, its job was woken and admitted elsewhere
   * in the meantime (or the entry was removed): nothing is entered again, so no entry is left behind for
   * a job that is already running. Confirmed: the wake stamp is cleared (a wake that came while the job
   * was still running found it in transit), the deadline is set anew, and the script hands off — it may
   * return the caller itself, so a slot that freed between the refusal and now is not lost.
   * Reply `{position (-1 — not confirmed), expired, woke}`.
   */
  park: `${LINE_PRELUDE}
local g = lineOf(2, ARGV[7])
local holder = ARGV[1]
local limit = tonumber(ARGV[3])
local lined = redis.call('EXISTS', g.l) == 1
prune(g.h)
pruneLine(g)
local score = redis.call('ZSCORE', g.l, holder)
local position = -1
local woke = {}
local entered = nil
if score and tonumber(score) == tonumber(ARGV[2]) then
  entered = now + tonumber(ARGV[4])
  redis.call('ZADD', g.ld, entered, holder)
  redis.call('HSET', g.lm, '__limit', limit)
  redis.call('HDEL', g.lm, 'w:' .. holder)
  position = redis.call('ZRANK', g.l, holder)
  woke = handOff(g, limit, tonumber(ARGV[5]), tonumber(ARGV[6]))
end
if lined then
  settle(g, entered)
end
return {position, expiredEntries, woke}
`,
  /**
   * Leave the line (the job is gone, or the caller gives up). KEYS as for `claim`. ARGV: holder,
   * sequence (empty — any), retry ms, claim window ms, group name. With a sequence only the entry of
   * that incarnation is removed: a wake that found an old run of the job gone must not remove the entry
   * of a newer run with the same holder. Removing an entitled entry entitles the next one, so the script
   * hands off at once. Reply `{removed, expired, woke}`.
   */
  unpark: `${LINE_PRELUDE}
local g = lineOf(2, ARGV[5])
local holder = ARGV[1]
local lined = redis.call('EXISTS', g.l) == 1
prune(g.h)
pruneLine(g)
local removed = 0
local score = redis.call('ZSCORE', g.l, holder)
if score and (ARGV[2] == '' or tonumber(score) == tonumber(ARGV[2])) then
  dropEntry(g, holder)
  removed = 1
end
local woke = {}
if lined then
  local limit = redis.call('HGET', g.lm, '__limit')
  if limit then
    woke = handOff(g, tonumber(limit), tonumber(ARGV[3]), tonumber(ARGV[4]))
  end
  settle(g)
end
return {removed, expiredEntries, woke}
`,
  /**
   * KEYS[1] — the line metadata. ARGV: holder. Clear the wake stamp of an entry this process could not
   * wake (its waker does not know the ticket's queue): a process that can wake it does so at once
   * instead of after the retry interval. Reply: 1 — cleared.
   */
  unstamp: `
return redis.call('HDEL', KEYS[1], 'w:' .. ARGV[1])
`,
  /**
   * Release with hand-off. KEYS: index, holders, line, deadlines, metadata, waiter queue, waiter
   * deadlines. ARGV: holder, waiter channel, retry ms, claim window ms, group name. Releases the slot,
   * wakes the first live waiter of `acquireWaiting` as `releaseNotify` does, and wakes the entitled line
   * entries by the last limit a claim or a park saw. The hand-off runs even if the holder held nothing:
   * a slot freed by expiry is handed off by the next release in the group. Reply `{removed, expired,
   * woke}`.
   */
  releaseHandOff: `${LINE_PRELUDE}
local g = lineOf(2, ARGV[5])
local removed = redis.call('ZREM', g.h, ARGV[1])
if removed == 1 then
  for _, member in ipairs(redis.call('ZRANGEBYSCORE', KEYS[7], '-inf', now)) do
    redis.call('ZREM', KEYS[6], member)
  end
  redis.call('ZREMRANGEBYSCORE', KEYS[7], '-inf', now)
  local head = redis.call('ZRANGE', KEYS[6], 0, 0)
  if head[1] then
    redis.call('PUBLISH', ARGV[2], head[1])
  end
end
local woke = {}
if redis.call('EXISTS', g.l) == 1 then
  prune(g.h)
  pruneLine(g)
  local limit = redis.call('HGET', g.lm, '__limit')
  if limit then
    woke = handOff(g, tonumber(limit), tonumber(ARGV[3]), tonumber(ARGV[4]))
  end
  settle(g)
end
return {removed, expiredEntries, woke}
`,
  /**
   * KEYS[1] — the index. ARGV: ZSCAN cursor, count. Removes index members whose line deadline passed
   * and returns one ZSCAN page of group names and the index size: `{nextCursor, names, size}`. Every
   * group present for a whole cycle of the cursor is returned at least once.
   */
  indexPage: `${LINE_PRELUDE}
redis.call('ZREMRANGEBYSCORE', IDX, '-inf', now)
local page = redis.call('ZSCAN', IDX, ARGV[1], 'COUNT', ARGV[2])
local names = {}
for i = 1, #page[2], 2 do
  names[#names + 1] = page[2][i]
end
return {page[1], names, redis.call('ZCARD', IDX)}
`,
  /**
   * One sweep over several groups. KEYS: index, then four keys per group in the order of ARGV.
   * ARGV: retry ms, claim window ms, group names. For each group: prune, hand off by its last limit,
   * settle; a group without a line leaves the index. Heals what no release woke: a slot freed by
   * expiry or `clear`, a raised limit, a waker that died between its script and its wake.
   * Reply `{{expired, woke} per group}`.
   */
  sweep: `${LINE_PRELUDE}
local out = {}
for i = 3, #ARGV do
  local g = lineOf(2 + (i - 3) * 4, ARGV[i])
  local lined = redis.call('EXISTS', g.l) == 1
  prune(g.h)
  expiredEntries = 0
  pruneLine(g)
  local list = {}
  if lined then
    local limit = redis.call('HGET', g.lm, '__limit')
    if limit then
      list = handOff(g, tonumber(limit), tonumber(ARGV[1]), tonumber(ARGV[2]))
    end
    settle(g)
  else
    redis.call('ZREM', IDX, g.name)
  end
  out[#out + 1] = {expiredEntries, list}
end
return out
`,
  /**
   * Snapshots of several lines. KEYS: index, then four keys per group in the order of ARGV. ARGV: group
   * names. Per group `{length, last limit ('-2' — none seen), live holders, woken entries, age of the
   * head ms (-1 — empty), expired entries removed}`; woken entries are counted in O(1): the metadata
   * holds one `t:` per entry, one `w:` per woken entry and the two counters. Reply: the list of
   * snapshots in the order of ARGV.
   */
  snapshot: `${LINE_PRELUDE}
local out = {}
for i = 1, #ARGV do
  local g = lineOf(2 + (i - 1) * 4, ARGV[i])
  local lined = redis.call('EXISTS', g.l) == 1
  prune(g.h)
  expiredEntries = 0
  pruneLine(g)
  local length = redis.call('ZCARD', g.l)
  local stamps = 0
  if length > 0 then
    stamps = redis.call('HLEN', g.lm) - length - redis.call('HEXISTS', g.lm, '__seq')
      - redis.call('HEXISTS', g.lm, '__limit')
  end
  local head = redis.call('ZRANGE', g.l, 0, 0, 'WITHSCORES')
  local age = -1
  if head[2] then
    age = math.max(0, now - math.floor(tonumber(head[2]) / 1000))
  end
  local limit = redis.call('HGET', g.lm, '__limit') or '-2'
  if lined then
    settle(g)
  end
  out[#out + 1] = {length, limit, redis.call('ZCARD', g.h), stamps, age, expiredEntries}
end
return out
`,
} as const;
