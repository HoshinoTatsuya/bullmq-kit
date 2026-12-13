import { LINE_PRELUDE } from './line-prelude.constant';

/**
 * Parking scripts: a per-group line of jobs that hit the limit (FIFO within a priority), next to the
 * group's holders. Layout of KEYS and the shared functions: `LINE_PRELUDE` (five prefix keys, then five
 * per group). A line without an entry of a priority above 0 has no order key and runs the commands of
 * 0.12 (plus one read of the group's pause where a pause decides something, only while the prefix has a
 * pause record: a group is paused, or a timed pause has ended and the pause bookkeeping has not removed
 * it yet). A woken entry is returned as four flat items `holder, ticket, sequence, stamp`; the client
 * wakes it (for BullMQ: promotes the delayed job, or only checks it once a wake has been confirmed) and
 * answers with `transit` (on its way), `unpark` (gone) or `unstamp` (this process cannot wake it), each
 * guarded by the sequence or the stamp the script returned.
 */
export const LINE_SCRIPTS = {
  /**
   * The line-aware take. KEYS: the prefix keys, holders, line, deadlines, metadata, order. ARGV: holder,
   * slot TTL ms, limit (-1 — none), retry ms, claim window ms, group name, ticket, entry TTL ms (ticket
   * empty — do not enter the line on a refusal), priority, the line's size cap (-1 — none).
   *
   * A holder takes a slot iff it already holds one (`held`, extended) or the group is not paused and its
   * place in the hand-off order is below the number of free slots; a caller with a ticket that is not in
   * the line counts as standing behind every entry of its priority or a higher one, a caller without a
   * ticket at the end, so it never overtakes a parked job of its priority. With a ticket, the entry takes
   * the claim's priority (keeping its sequence), and the job's entry is found by the ticket: a job that comes back
   * under another holder keeps its place (the entry moves to the new holder). Admitted: the entry leaves
   * the line and the next entitled entries are woken (several slots may be free). Refused with a ticket:
   * the caller ENTERS the line here, at the moment of the refusal, keeping its sequence if it is already
   * there (a job woken by its safety delay and refused again keeps its place); its wake stamp is cleared,
   * it is parked again. Entering before the job is made wakeable (BullMQ: before `moveToDelayed`) is safe:
   * a wake that comes too early finds the job still running and leaves the entry in place, and `park`
   * re-checks capacity afterwards. A refused caller with a ticket and no entry does not enter a line that
   * already holds the cap (code 4, `full`): the check is here, in the script that adds the entry, so it
   * holds under concurrent claims. With a priority above 0 a caller that enters (or moves its entry to it)
   * starts the line's priority order if the line has none. Reply `{code, retryAfterMs, position, sequence,
   * other, length, expired, woke}` (`length` — the line's length when it refused a new entry, code 4,
   * otherwise -1):
   * codes as for `acquire` (3 — paused, 4 — full); `position` — the caller's place (0-based) on a refusal, otherwise -1;
   * `sequence` — its entry's order key, '' if it has none; `other` — the group whose line held this ticket
   * before ('' — none): on a refusal the client removes that entry (a job waits in one line at a time), on
   * an admission it marks it `away`.
   */
  claim: `${LINE_PRELUDE}
local g = lineOf(6, ARGV[6])
local holder = ARGV[1]
local limit = tonumber(ARGV[3])
local ticket = ARGV[7]
local priority = tonumber(ARGV[9])
local cap = tonumber(ARGV[10])
local lined = g.lined
prune(g.h)
if lined then
  pruneLine(g)
  if g.ordered then
    ordering().trim(g)
  end
  redis.call('HSET', g.lm, '__limit', limit)
  if ticket ~= '' then
    local was = memberOf(g, ticket)
    if was and was ~= holder then
      local own = redis.call('ZSCORE', g.l, holder)
      if own then
        -- Two entries of one job (two holders): the holder keeps the earlier place.
        local older = redis.call('ZSCORE', g.l, was)
        dropEntry(g, was)
        if older and tonumber(older) < tonumber(own) then
          redis.call('ZADD', g.l, older, holder)
          if g.ordered then
            -- The holder's own sequence is gone; its priority is set at the older one below.
            ordering().drop(g, own)
          end
        end
      else
        -- The job came back under another holder: its entry moves over and keeps its place.
        local old = redis.call('ZSCORE', g.l, was)
        local score = old or asScore(nextSeq(g))
        local deadline = redis.call('ZSCORE', g.ld, was)
        local stamp = redis.call('HGET', g.lm, 'w:' .. was)
        redis.call('ZREM', g.l, was)
        redis.call('ZREM', g.ld, was)
        redis.call('HDEL', g.lm, 't:' .. was, 'w:' .. was)
        redis.call('ZADD', g.l, score, holder)
        if deadline then
          redis.call('ZADD', g.ld, deadline, holder)
        end
        redis.call('HSET', g.lm, 't:' .. holder, ticket, 'k:' .. ticket, holder)
        if stamp then
          redis.call('HSET', g.lm, 'w:' .. holder, stamp)
        end
      end
    end
    -- The job's priority now (it may have changed while it waited): its entry moves to it, keeping its
    -- sequence (the order names entries by sequence, so an entry that moved to another holder above keeps
    -- its members). A FIFO line with an entry of priority 0 has nothing to move; the first priority above 0
    -- starts the order with one ZADD.
    if g.ordered or priority > 0 then
      local mine = redis.call('ZSCORE', g.l, holder)
      if mine then
        ordering().set(g, mine, priority)
      end
    end
  end
end
local other = ''
if ticket ~= '' then
  local at = redis.call('HGET', LT, ticket)
  if at and at ~= g.name then
    other = at
  end
end
local code, after, position, seq, entered, length = 1, -1, -1, '', nil, -1
if redis.call('ZSCORE', g.h, holder) then
  redis.call('ZADD', g.h, now + tonumber(ARGV[2]), holder)
  expireByLatest(g.h)
  code = 2
else
  local rank
  if g.ordered then
    rank = ordering().rank(g, holder)
  else
    rank = redis.call('ZRANK', g.l, holder)
  end
  if not rank then
    if ticket ~= '' and g.ordered then
      rank = ordering().place(g, priority)
    else
      -- Every entry of a FIFO line has priority 0: a newcomer of any priority stands behind them all.
      rank = redis.call('ZCARD', g.l)
    end
  end
  local free = rank + 1
  if limit >= 0 then
    free = limit - redis.call('ZCARD', g.h)
  end
  local paused = pausedLine(g)
  if not paused and rank < free then
    redis.call('ZADD', g.h, now + tonumber(ARGV[2]), holder)
    expireByLatest(g.h)
  else
    if paused then
      -- Retry when the pause ends; -1 — it does not end by itself.
      code, after = 3, -1
      if paused ~= 0 then
        after = math.max(1, paused - now)
      end
    else
      code, after = 0, retryAfter(g.h, limit)
    end
    position = rank
    if ticket ~= '' then
      local score = redis.call('ZSCORE', g.l, holder)
      local enter = true
      if score then
        seq = asScore(tonumber(score))
        local previous = redis.call('HGET', g.lm, 't:' .. holder)
        if previous and previous ~= ticket and redis.call('HGET', g.lm, 'k:' .. previous) == holder then
          redis.call('HDEL', g.lm, 'k:' .. previous)
        end
      elseif cap >= 0 and redis.call('ZCARD', g.l) >= cap then
        code, enter = 4, false
        length = redis.call('ZCARD', g.l)
      else
        seq = asScore(nextSeq(g))
        redis.call('ZADD', g.l, seq, holder)
        if priority > 0 then
          -- Into the order (the first entry of a priority above 0 creates it: one ZADD, whatever the line's
          -- length); an entry of priority 0 is only in the line.
          ordering().set(g, seq, priority)
        end
      end
      if enter then
        redis.call('HDEL', g.lm, 'w:' .. holder)
        redis.call('HSET', g.lm, 't:' .. holder, ticket, 'k:' .. ticket, holder, '__limit', limit)
        redis.call('HSET', LT, ticket, g.name)
        entered = now + tonumber(ARGV[8])
        setDeadline(g, holder, entered)
        lined = true
      end
    end
  end
end
local woke = {}
if lined then
  if code == 1 or code == 2 then
    dropEntry(g, holder)
  end
  woke = handOff(g, limit, tonumber(ARGV[4]), tonumber(ARGV[5]))
  settle(g, entered)
end
return {code, after, position, seq, other, length, expiredEntries, woke}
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
   * return the caller itself, so a slot that freed between the refusal and now is not lost (unless the
   * group is paused). `position` is the place in the hand-off order. Reply `{position (-1 — not
   * confirmed), expired, woke}`.
   */
  park: `${LINE_PRELUDE}
local g = lineOf(6, ARGV[7])
local holder = ARGV[1]
local limit = tonumber(ARGV[3])
local position = -1
local woke = {}
if g.lined then
  prune(g.h)
  pruneLine(g)
  if g.ordered then
    ordering().trim(g)
  end
  local score = redis.call('ZSCORE', g.l, holder)
  local entered = nil
  if score and tonumber(score) == tonumber(ARGV[2]) then
    entered = now + tonumber(ARGV[4])
    setDeadline(g, holder, entered)
    redis.call('HSET', g.lm, '__limit', limit)
    redis.call('HDEL', g.lm, 'w:' .. holder)
    if g.ordered then
      position = ordering().rank(g, holder)
    else
      position = redis.call('ZRANK', g.l, holder)
    end
    woke = handOff(g, limit, tonumber(ARGV[5]), tonumber(ARGV[6]))
  end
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
local g = lineOf(6, ARGV[5])
local holder = ARGV[1]
local removed = 0
local woke = {}
if g.lined then
  prune(g.h)
  pruneLine(g)
  if g.ordered then
    ordering().trim(g)
  end
  local score = redis.call('ZSCORE', g.l, holder)
  if score and (ARGV[2] == '' or tonumber(score) == tonumber(ARGV[2])) then
    dropEntry(g, holder)
    removed = 1
  end
  local limit = redis.call('HGET', g.lm, '__limit')
  if limit then
    woke = handOff(g, tonumber(limit), tonumber(ARGV[3]), tonumber(ARGV[4]))
  end
  settle(g)
end
return {removed, expiredEntries, woke}
`,
  /**
   * Remove several entries whose jobs a wake or a look-ahead check found gone. KEYS as for `claim`. ARGV:
   * retry ms, claim window ms, group name, look-ahead count, then holder/sequence pairs (one batch, at most
   * `PRUNE_BATCH`). Each entry is removed only if it is still that sequence. Hands off once, like `unpark`,
   * and returns up to the look-ahead count of entries BEHIND the entitled ones in the hand-off order (not
   * stamped, not woken) for
   * a look-ahead check: garbage in a line usually comes in runs (a drain, a removal of old jobs). Reply
   * `{removed, expired, woke, probe}`, `probe` as three flat items per entry: holder, ticket, sequence.
   */
  unparkMany: `${LINE_PRELUDE}
local g = lineOf(6, ARGV[3])
local removed = 0
local woke = {}
local probe = {}
if g.lined then
  prune(g.h)
  pruneLine(g)
  if g.ordered then
    ordering().trim(g)
  end
  for i = 5, #ARGV, 2 do
    local score = redis.call('ZSCORE', g.l, ARGV[i])
    if score and tonumber(score) == tonumber(ARGV[i + 1]) then
      dropEntry(g, ARGV[i])
      removed = removed + 1
    end
  end
  local limit = redis.call('HGET', g.lm, '__limit')
  if limit then
    limit = tonumber(limit)
    woke = handOff(g, limit, tonumber(ARGV[1]), tonumber(ARGV[2]))
    local want = tonumber(ARGV[4])
    local length = redis.call('ZCARD', g.l)
    local skip = length
    if limit >= 0 then
      skip = math.max(0, math.min(length, limit - redis.call('ZCARD', g.h)))
    end
    if want > 0 and skip < length and not g.ordered then
      -- Behind the entitled ones in the line, by sequence (FIFO).
      local items = redis.call('ZRANGE', g.l, skip, skip + want - 1, 'WITHSCORES')
      for j = 1, #items, 2 do
        probe[#probe + 1] = items[j]
        probe[#probe + 1] = redis.call('HGET', g.lm, 't:' .. items[j]) or ''
        probe[#probe + 1] = items[j + 1]
      end
    elseif want > 0 and skip < length then
      -- Behind the entitled ones in the hand-off order: the entries of priority 0 from place \`skip\` among
      -- them (found by a binary search, not walked), then the order (members of removed entries skipped).
      local o = ordering()
      local zeros = o.zeros(g)
      local found, member, seq = nil, nil, nil
      if skip < zeros then
        found, member, seq = o.zeroAt(g, skip)
      end
      while found and #probe < 3 * want do
        probe[#probe + 1] = member
        probe[#probe + 1] = redis.call('HGET', g.lm, 't:' .. member) or ''
        probe[#probe + 1] = seq
        found, member, seq = o.zeroFrom(g, found + 1)
      end
      local rest = want - #probe / 3
      if rest > 0 then
        local offset = math.max(0, skip - zeros)
        for _, key in ipairs(redis.call('ZRANGE', g.lp, offset, offset + rest - 1)) do
          if string.sub(key, 1, 1) == '#' then
            break
          end
          member = o.holderAt(g, key)
          if member then
            probe[#probe + 1] = member
            probe[#probe + 1] = redis.call('HGET', g.lm, 't:' .. member) or ''
            probe[#probe + 1] = asScore(tonumber(key))
          end
        end
      end
    end
  end
  settle(g)
end
return {removed, expiredEntries, woke, probe}
`,
  /**
   * Remove a ticket's entry from a group's line by the ticket (the job entered another group's line: it
   * waits in one line at a time). KEYS as for `claim`. ARGV: ticket, retry ms, claim window ms, group
   * name. Hands off like `unpark`. Reply `{removed, expired, woke}`.
   */
  leave: `${LINE_PRELUDE}
local g = lineOf(6, ARGV[4])
local removed = 0
local woke = {}
if g.lined then
  prune(g.h)
  pruneLine(g)
  if g.ordered then
    ordering().trim(g)
  end
  local member = memberOf(g, ARGV[1])
  if member then
    dropEntry(g, member)
    removed = 1
  end
  local limit = redis.call('HGET', g.lm, '__limit')
  if limit then
    woke = handOff(g, tonumber(limit), tonumber(ARGV[2]), tonumber(ARGV[3]))
  end
  settle(g)
end
return {removed, expiredEntries, woke}
`,
  /**
   * The ticket's job took a slot in ANOTHER group while its entry here was woken or parked. KEYS as for
   * `claim`. ARGV: ticket, retry ms, group name. The entry keeps its place for `retryMs` (a job that takes
   * several groups in a row claims this one next) and is never renewed by a check (mode 2): if the job
   * does not claim here, the entry expires instead of reserving a slot for as long as the job runs
   * elsewhere. Reply `{marked, expired}`.
   */
  away: `${LINE_PRELUDE}
local g = lineOf(6, ARGV[3])
local marked = 0
if g.lined then
  pruneLine(g)
  local member = memberOf(g, ARGV[1])
  if member then
    local retryMs = tonumber(ARGV[2])
    local deadline = redis.call('ZSCORE', g.ld, member)
    if not deadline or tonumber(deadline) > now + retryMs then
      setDeadline(g, member, now + retryMs)
    end
    writeStamp(g, member, retryMs, '2')
    marked = 1
  end
  settle(g)
end
return {marked, expiredEntries}
`,
  /**
   * A wake found the job on its way (moved by this wake, or already waiting, prioritized or active).
   * KEYS as for `claim`. ARGV: holder, sequence, stamp (from the script that woke it), retry ms, claim
   * window ms, group name. Only the entry of that sequence and of that very wake is touched: a later
   * park or wake changed the stamp, and this answer is then stale. The entry's deadline is renewed to
   * `windowMs` from now and a first confirmation sets mode 1 (next check after `retryMs`; every later
   * check doubles the interval, up to `windowMs / 2`, so a renewal always comes before the deadline); an
   * entry whose job took a slot elsewhere (mode 2) is not renewed. Reply: 1 — renewed.
   */
  transit: `${LINE_PRELUDE}
local g = lineOf(6, ARGV[6])
local holder = ARGV[1]
local done = 0
if g.lined then
  local score = redis.call('ZSCORE', g.l, holder)
  if score and tonumber(score) == tonumber(ARGV[2]) and redis.call('HGET', g.lm, 'w:' .. holder) == ARGV[3] then
    local _, mode = readStamp(g, holder)
    if mode ~= '2' then
      local deadline = now + tonumber(ARGV[5])
      setDeadline(g, holder, deadline)
      if mode == '0' then
        -- The first confirmation: checked after retry ms, then at the doubling interval the wake sets.
        writeStamp(g, holder, tonumber(ARGV[4]), '1')
      end
      settle(g, deadline)
      done = 1
    end
  end
end
return done
`,
  /**
   * KEYS[1] — the line metadata. ARGV: holder, stamp. Clear the wake stamp of an entry this process could
   * not wake (its waker does not know the ticket's queue), if no other wake happened since: a process that
   * can wake it does so at once instead of after the retry interval. Reply: 1 — cleared.
   */
  unstamp: `
if redis.call('HGET', KEYS[1], 'w:' .. ARGV[1]) == ARGV[2] then
  return redis.call('HDEL', KEYS[1], 'w:' .. ARGV[1])
end
return 0
`,
  /**
   * Release with hand-off. KEYS: the prefix keys, holders, line, deadlines, metadata, order, waiter queue,
   * waiter deadlines. ARGV: holder, waiter channel, retry ms, claim window ms, group name. Releases the
   * slot, wakes the first live waiter of `acquireWaiting` as `releaseNotify` does, and wakes the entitled
   * line entries by the last limit a claim or a park saw — neither while the group is paused (then only the
   * due checks of entries woken before the pause run). The
   * hand-off runs even if the holder held nothing: a slot freed by expiry is handed off by the next release
   * in the group. Reply `{removed, expired, woke}`.
   */
  releaseHandOff: `${LINE_PRELUDE}
local g = lineOf(6, ARGV[5])
local removed = redis.call('ZREM', g.h, ARGV[1])
local lined = g.lined
if removed == 1 then
  for _, member in ipairs(redis.call('ZRANGEBYSCORE', KEYS[12], '-inf', now)) do
    redis.call('ZREM', KEYS[11], member)
  end
  redis.call('ZREMRANGEBYSCORE', KEYS[12], '-inf', now)
  local head = redis.call('ZRANGE', KEYS[11], 0, 0)
  if head[1] and not pausedLine(g) then
    redis.call('PUBLISH', ARGV[2], head[1])
  end
end
local woke = {}
if lined then
  prune(g.h)
  pruneLine(g)
  if g.ordered then
    ordering().trim(g)
  end
  local limit = redis.call('HGET', g.lm, '__limit')
  if limit then
    woke = handOff(g, tonumber(limit), tonumber(ARGV[3]), tonumber(ARGV[4]))
  end
  settle(g)
end
return {removed, expiredEntries, woke}
`,
  /**
   * Resume a group with a line. KEYS: the prefix keys, holders, line, deadlines, metadata, order, waiter
   * queue, waiter deadlines, the starts of the pauses. ARGV: group name, waiter channel, retry ms, claim
   * window ms. Removes the pause and, if there was one (live, or over by time and not removed yet: nothing
   * has handed the line off since it ended), wakes the first live waiter of `acquireWaiting` and the
   * entitled entries of the line by its last limit at once (not at the next sweep). Reply `{was (1 — the
   * group was paused, 2 — its pause had ended by itself and the caller reports that end, 0 — not paused),
   * expired, woke}`.
   */
  resume: `${LINE_PRELUDE}
local g = lineOf(6, ARGV[1])
local was = 0
if pausedLine(g) then
  was = 1
elseif redis.call('ZSCORE', PAUSE, g.name) then
  was = 2
end
redis.call('ZREM', PAUSE, g.name)
g.paused = false
redis.call('ZREM', KEYS[13], g.name)
local woke = {}
if was ~= 0 then
  for _, member in ipairs(redis.call('ZRANGEBYSCORE', KEYS[12], '-inf', now)) do
    redis.call('ZREM', KEYS[11], member)
  end
  redis.call('ZREMRANGEBYSCORE', KEYS[12], '-inf', now)
  local head = redis.call('ZRANGE', KEYS[11], 0, 0)
  if head[1] then
    redis.call('PUBLISH', ARGV[2], head[1])
  end
  if g.lined then
    prune(g.h)
    pruneLine(g)
    if g.ordered then
      ordering().trim(g)
    end
    local limit = redis.call('HGET', g.lm, '__limit')
    if limit then
      woke = handOff(g, tonumber(limit), tonumber(ARGV[3]), tonumber(ARGV[4]))
    end
    settle(g)
  end
end
return {was, expiredEntries, woke}
`,
  /**
   * KEYS[1] — the prefix's sweep lease. ARGV: token, TTL ms. Takes the lease if it is free or renews it if
   * this token holds it. Reply: 1 — held by this token, 0 — held by another.
   */
  sweepLease: `
local holder = redis.call('GET', KEYS[1])
if holder and holder ~= ARGV[1] then
  return 0
end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return 1
`,
  /**
   * KEYS: the prefix keys. ARGV: ZSCAN cursor, count. Removes index members whose line deadline passed
   * (and a batch of expired ticket records) and returns one ZSCAN page of group names and the index size:
   * `{nextCursor, names, size}`. Every group present for a whole cycle of the cursor is returned at least
   * once.
   */
  indexPage: `${LINE_PRELUDE}
for _, name in ipairs(redis.call('ZRANGEBYSCORE', IDX, '-inf', now)) do
  redis.call('ZREM', LHEAD, name)
end
redis.call('ZREMRANGEBYSCORE', IDX, '-inf', now)
prunePrefix()
local page = redis.call('ZSCAN', IDX, ARGV[1], 'COUNT', ARGV[2])
local names = {}
for i = 1, #page[2], 2 do
  names[#names + 1] = page[2][i]
end
return {page[1], names, redis.call('ZCARD', IDX)}
`,
  /**
   * KEYS: the prefix keys. ARGV: count. The `count` oldest heads of the prefix by the heads index, each
   * `name, age ms` by its stored head (a head whose entry expired unpruned is younger in truth, never
   * older), skipping and removing members whose line has expired (their index deadline passed or they
   * left the index), and the size of the heads index after that: `{pairs, size}`.
   */
  heads: `${LINE_PRELUDE}
local out = {}
local count = tonumber(ARGV[1])
for _ = 1, 4 do
  local batch = redis.call('ZRANGE', LHEAD, 0, count - 1, 'WITHSCORES')
  local stale = 0
  out = {}
  for i = 1, #batch, 2 do
    local deadline = redis.call('ZSCORE', IDX, batch[i])
    if deadline and tonumber(deadline) > now then
      out[#out + 1] = batch[i]
      out[#out + 1] = math.max(0, now - math.floor(tonumber(batch[i + 1]) / 1000))
    else
      redis.call('ZREM', LHEAD, batch[i])
      stale = stale + 1
    end
  end
  if stale == 0 then
    break
  end
end
return {out, redis.call('ZCARD', LHEAD)}
`,
  /**
   * One sweep over several groups. KEYS: the prefix keys, then five keys per group in the order of ARGV.
   * ARGV: retry ms, claim window ms, group names. For each group: prune, hand off by its last limit,
   * settle; a group without a line leaves the index. Heals what no release woke: a slot freed by
   * expiry or `clear`, a raised limit, a waker that died between its script and its wake, and the checks
   * of woken entries that are due. Reply `{{expired, woke} per group}`.
   */
  sweep: `${LINE_PRELUDE}
local out = {}
for i = 3, #ARGV do
  local g = lineOf(6 + (i - 3) * 5, ARGV[i])
  local lined = g.lined
  prune(g.h)
  expiredEntries = 0
  local list = {}
  if lined then
    pruneLine(g)
    if g.ordered then
      ordering().trim(g)
    end
    local limit = redis.call('HGET', g.lm, '__limit')
    if limit then
      list = handOff(g, tonumber(limit), tonumber(ARGV[1]), tonumber(ARGV[2]))
    end
    settle(g)
  else
    redis.call('ZREM', IDX, g.name)
    redis.call('ZREM', LHEAD, g.name)
  end
  out[#out + 1] = {expiredEntries, list}
end
return out
`,
  /**
   * Snapshots of several lines. KEYS: the prefix keys, then five keys per group in the order of ARGV.
   * ARGV: group names. Per group `{length, last limit ('-2' — none seen), live holders, woken entries, age
   * of the OLDEST entry ms (the head of the line by sequence, whatever its priority; -1 — empty), expired
   * entries removed, paused (1/0)}`; woken entries are counted in O(1): the
   * metadata holds one `t:` and one `k:` per entry, one `w:` per woken entry and up to three counters.
   * Reply: the list of snapshots in the order of ARGV.
   */
  snapshot: `${LINE_PRELUDE}
local out = {}
for i = 1, #ARGV do
  local g = lineOf(6 + (i - 1) * 5, ARGV[i])
  local lined = g.lined
  prune(g.h)
  expiredEntries = 0
  if lined then
    pruneLine(g)
  end
  local length = redis.call('ZCARD', g.l)
  local stamps = 0
  if length > 0 then
    stamps = redis.call('HLEN', g.lm) - 2 * length - redis.call('HEXISTS', g.lm, '__seq')
      - redis.call('HEXISTS', g.lm, '__limit') - redis.call('HEXISTS', g.lm, '__gen')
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
  local paused = 0
  if pausedLine(g) then
    paused = 1
  end
  out[#out + 1] = {length, limit, redis.call('ZCARD', g.h), stamps, age, expiredEntries, paused}
end
return out
`,
} as const;
