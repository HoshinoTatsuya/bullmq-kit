import { LINE_DEFAULTS } from './line-defaults.constant';
import { PRELUDE } from './scripts.constant';

/**
 * The shared Lua of the parking scripts, after the group prelude (`now`, `prune`, `expireByLatest`,
 * `retryAfter`; the pause is read here, by `pausedLine`). KEYS[1..5] are the prefix-wide keys: the line index (score — the latest
 * deadline of a group's line), the ticket map (hash, ticket → the group whose line holds it), the ticket
 * deadlines (score — the deadline of that entry), the heads (score — the sequence of the group's first
 * entry, so the lowest score is the oldest head of the prefix; `settle` keeps it, see `lineSummary`) and
 * the pauses (score — when a group's pause ends, 0 — never by itself). Every group then takes five keys in
 * a row: its holders, its line (score = sequence), the entry deadlines (score = Redis time), the line
 * metadata (`t:<holder>` ticket, `k:<ticket>` holder, `w:<holder>` wake stamp, `__seq`, `__limit`,
 * `__gen`) and the line's ORDER (below). Every key comes from `KEYS`: the scripts build no key names, so
 * they work on Redis Cluster (one slot through the prefix hash tag) and on servers that refuse undeclared
 * keys.
 *
 * - The line itself (`~l:`) keeps the 0.12 layout — score = sequence — so its head is the OLDEST entry
 *   (the age, the heads index) and a 0.12 instance on the same Redis reads and changes it as before. A
 *   line whose entries all have priority 0 is handed off in that order (FIFO) and runs the 0.12 commands:
 *   it has no order key, and every script learns that from the one `EXISTS` it issues anyway (over the
 *   line, the order key and the prefix's pauses together, see `lineOf`). The functions of the order are
 *   built only by a script that needs them (`ordering`): Lua creates every function a script defines each
 *   time the script runs, so a FIFO line does not pay for them either.
 * - The order (`~lp:`, since 0.13) holds ONLY the entries with a priority above 0, two members each,
 *   both named by the entry's sequence (17 digits): the member `<sequence>` scored by the priority (so
 *   `ZRANGE` gives priority 1, 2, … and FIFO within one priority: the zero-padded sequence sorts as a
 *   number) and the member `#<sequence>` scored by the sequence itself (every sequence is above
 *   `MAX_PRIORITY`, so these sort after every priority and count the prioritized entries between two
 *   sequences). An entry of priority 0 is only in the line. By BullMQ's convention the hand-off order is
 *   every entry of priority 0 in the line's own order, then the order. An entry's place and a newcomer's
 *   are counted (`rank`, `place`: `ZRANK` and `ZCOUNT`), the entries of priority 0 behind a run of
 *   prioritized ones are found by a search over the line (`zeroFrom`, `zeroAt`: logarithmic in the
 *   distance), so no script ever copies the line or walks a run of
 *   prioritized entries: the first priority above 0 is one `ZADD`, and the order key disappears by
 *   itself when its last member is removed (Redis deletes an empty sorted set).
 * - A 0.12 instance knows only the line. An entry it enters has priority 0 — exactly what an entry
 *   missing from the order means. An entry it moves to another holder keeps its sequence, so its members
 *   still name it (the holder of a sequence is read from the line, `holderAt`). An entry it removes leaves
 *   its two members behind: the hand-off removes such a member when it meets it, every script removes
 *   them from the head of the order (`trim`), and until then they only make a place counted from the order
 *   smaller (an entry may be admitted a few places early, as 0.12 admits in FIFO order anyway) — never
 *   larger (a place is clamped at 0 only as a whole), so a woken entry is never refused for them. Nor do they
 *   leave a free slot to the next sweep: the hand-off drops them without spending its budget and, having
 *   dropped any, walks the entries of priority 0 again. They can make a prioritized entry be woken ahead of
 *   an entry of priority 0 they hid: the order, never the limit. An order left without its line (a 0.12 instance
 *   emptied the line, or the line expired before the order's margin) is deleted by the next script on the
 *   group.
 *
 * - The sequence is `max(last + 1, now · 1000)`: strictly increasing within a group, also across an
 *   emptied line (the floor outlives the line, see `settle`) and after the floor expired (the clock has
 *   passed it by then), so an `unpark` guarded by an old sequence can never match a newer entry of the
 *   same holder, and a sequence names one entry of the group. It also dates the entry: the head's age
 *   is `now − seq / 1000`. Exact in a double until the year 2255.
 * - An entry is the JOB's (its ticket), not the holder string's: `k:<ticket>` finds it when the job comes
 *   back under another holder, and the ticket map finds it when the job comes back in another group.
 * - `handOff` is the only place that decides who is woken: the first `free` live entries of the line
 *   (`free = limit − live holders`) in the hand-off order. The woken entries RESERVE the free slots: a
 *   caller that is not one of them is refused (`claim` admits by place in the order, `acquire` counts the
 *   live entries) — unless its priority is strictly higher than a woken entry's: it then stands ahead of
 *   that entry in the order and takes the slot, and the woken job parks again in its place. While the group
 *   is paused nothing is woken for the first time; the entries woken before the pause go on being checked
 *   (and woken again) when due, so a job that waits through the pause keeps its place. The pause is read
 *   at most once per group and script, only where it decides something (`pausedLine`), and not at all
 *   while the prefix has no pause record (`lineOf`; a timed pause that has ended stays recorded until the
 *   pause bookkeeping removes it). The wake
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
local IDX, LT, LTD, LHEAD, PAUSE = KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5]
local MAXP = ${LINE_DEFAULTS.MAX_PRIORITY}
local expiredEntries = 0
local orderKit = nil
-- A group's keys and state. ONE EXISTS tells whether the group has a line, whether that line keeps a
-- priority order and whether the prefix has a pause record (\`~pu\`: a group is paused, or a timed pause
-- ended and is not removed yet; 0.12 issued one EXISTS over the line):
-- EXISTS counts a key once per mention, so with the line named once, the order twice and the pauses four
-- times its reply is a bit set. \`lined\` — the line exists; \`ordered\` — it has an order (an entry of a
-- priority above 0; \`settle\` clears it once the order key is gone); \`paused\` — the group's pause once
-- known (false — none, without a read while the prefix has no pause record). An order without its line (a
-- 0.12 instance emptied the line, or the line expired within the order's margin) is deleted here.
local function lineOf(offset, name)
  local g = {
    h = KEYS[offset],
    l = KEYS[offset + 1],
    ld = KEYS[offset + 2],
    lm = KEYS[offset + 3],
    lp = KEYS[offset + 4],
    name = name,
    lined = false,
    ordered = false,
  }
  local bits = redis.call('EXISTS', g.l, g.lp, g.lp, PAUSE, PAUSE, PAUSE, PAUSE)
  if bits < 4 then
    g.paused = false
  end
  bits = bits % 4
  if bits == 2 then
    redis.call('DEL', g.lp)
  end
  g.lined = bits % 2 == 1
  g.ordered = bits == 3
  return g
end
-- The group's pause: when it ends (0 — not by itself), or false when the group is not paused (never
-- paused, resumed, or its pause is over by Redis time). Read at most once per script.
local function pausedLine(g)
  if g.paused == nil then
    g.paused = false
    local ends = redis.call('ZSCORE', PAUSE, g.name)
    if ends then
      ends = tonumber(ends)
      if ends == 0 or ends > now then
        g.paused = ends
      end
    end
  end
  return g.paused
end
local function asScore(value)
  return string.format('%.0f', value)
end
-- The functions of a line's priority order, built on the first call: a script that meets no order
-- defines none of them. None of them reads or writes more than a constant number of members, except the
-- searches of the line (two commands per step, steps logarithmic in the distance searched).
local function ordering()
  if orderKit then
    return orderKit
  end
  local o = {}
  -- The order members of a sequence: \`key\` (scored by the priority) and \`'#' .. key\` (by the sequence).
  function o.key(seq)
    return string.format('%017.0f', tonumber(seq))
  end
  -- The entry of a sequence takes a priority: above 0 — its two members (one ZADD; the first one creates
  -- the order), 0 — none (the last removal deletes the order: Redis drops an empty sorted set).
  function o.set(g, seq, priority)
    local key = o.key(seq)
    if priority > 0 then
      redis.call('ZADD', g.lp, priority, key, asScore(tonumber(seq)), '#' .. key)
      g.ordered = true
    elseif g.ordered then
      redis.call('ZREM', g.lp, key, '#' .. key)
    end
  end
  function o.drop(g, seq)
    local key = o.key(seq)
    redis.call('ZREM', g.lp, key, '#' .. key)
  end
  -- The holder of the line's entry of a sequence (a 0.12 instance may have moved it to another holder),
  -- nil if the line has none (a 0.12 instance removed it).
  function o.holderAt(g, key)
    return redis.call('ZRANGEBYSCORE', g.l, key, key, 'LIMIT', 0, 1)[1]
  end
  -- The entries of priority 0: the line minus the order's priority members. Members a 0.12 instance left
  -- behind make it smaller than the truth, below 0 too: \`rank\` and \`place\` add the members ahead
  -- (which those members make larger) before they clamp, so their sum stays at most the true place.
  function o.zerosRaw(g)
    return redis.call('ZCARD', g.l) - redis.call('ZCOUNT', g.lp, 1, MAXP)
  end
  function o.zeros(g)
    return math.max(0, o.zerosRaw(g))
  end
  -- An entry's place in the hand-off order (0-based), nil if the holder has no entry: a prioritized entry
  -- stands behind every entry of priority 0 and the prioritized entries ahead of it in the order; an entry
  -- of priority 0 behind the entries of the line ahead of it minus the prioritized ones among them.
  function o.rank(g, holder)
    local seq = redis.call('ZSCORE', g.l, holder)
    if not seq then
      return nil
    end
    local key = o.key(seq)
    if redis.call('ZSCORE', g.lp, key) then
      return math.max(0, o.zerosRaw(g) + redis.call('ZRANK', g.lp, key))
    end
    return math.max(0, redis.call('ZRANK', g.l, holder) - redis.call('ZCOUNT', g.lp, '(' .. MAXP, '(' .. seq))
  end
  -- A newcomer's place: behind every entry of its priority or a higher one (priority 0 is the highest).
  function o.place(g, priority)
    local zeros = o.zerosRaw(g)
    if priority > 0 then
      return math.max(0, zeros + redis.call('ZCOUNT', g.lp, 1, priority))
    end
    return math.max(0, zeros)
  end
  -- The entry of the line at a position: holder, sequence.
  local function at(g, position)
    local entry = redis.call('ZRANGE', g.l, position, position, 'WITHSCORES')
    return entry[1], entry[2]
  end
  -- The first entry of priority 0 at a position \`from\` or behind it: position, holder, sequence, or nil.
  -- The entry at \`from\` is checked directly; behind a prioritized one, a search finds the first position
  -- j where the entries from \`from\` to j outnumber the prioritized ones (\`#\` members) between their
  -- sequences: first whether any such j exists (the entries to the end against the \`#\` members from
  -- \`from\` on), then positions 1, 2, 4, … places ahead until one is found, then halving between the last
  -- two — so finding an entry d places ahead costs about 2·log2(d) steps of two commands. The search holds
  -- that count above 0 at its upper bound and at most 0 just below its lower one, so the position found
  -- adds an entry and no \`#\` member: an entry of priority 0, even when members a 0.12 instance left
  -- behind blur the counts (they can only hide such an entry, never invent one).
  function o.zeroFrom(g, from)
    local holder, seq = at(g, from)
    if not holder then
      return nil
    end
    if not redis.call('ZSCORE', g.lp, o.key(seq)) then
      return from, holder, seq
    end
    local n = redis.call('ZCARD', g.l)
    if n - from <= redis.call('ZCOUNT', g.lp, seq, '+inf') then
      return nil
    end
    local function more(position)
      local h, s = at(g, position)
      return position - from + 1 > redis.call('ZCOUNT', g.lp, seq, s), h, s
    end
    local lo, step = from + 1, 1
    local hi, h, s
    while true do
      local probe = math.min(from + step, n - 1)
      local yes, ph, ps = more(probe)
      if yes then
        hi, h, s = probe, ph, ps
        break
      end
      if probe >= n - 1 then
        return nil
      end
      lo = probe + 1
      step = step * 2
    end
    while lo < hi do
      local mid = math.floor((lo + hi) / 2)
      local yes, mh, ms = more(mid)
      if yes then
        hi, h, s = mid, mh, ms
      else
        lo = mid + 1
      end
    end
    return hi, h, s
  end
  -- The entry of priority 0 at place \`k\` (0-based) among them: the first position j where the entries up
  -- to j minus the prioritized ones among them exceed k (a binary search over the line, with the same
  -- guarantee as \`zeroFrom\`'s).
  function o.zeroAt(g, k)
    local lo, hi = k, redis.call('ZCARD', g.l) - 1
    if lo > hi then
      return nil
    end
    local function more(position)
      local h, s = at(g, position)
      return position + 1 - redis.call('ZCOUNT', g.lp, '(' .. MAXP, s) > k, h, s
    end
    local found, h, s = more(hi)
    if not found then
      return nil
    end
    while lo < hi do
      local mid = math.floor((lo + hi) / 2)
      local yes, mh, ms = more(mid)
      if yes then
        hi, h, s = mid, mh, ms
      else
        lo = mid + 1
      end
    end
    return hi, h, s
  end
  -- Members a 0.12 instance left behind (it removed their entry) are removed from the head of the order:
  -- the next one to hand off is always a live entry or none, and an order whose last prioritized entry 0.12
  -- removed disappears. Up to \`ORDER_LEFTOVERS_PER_SCRIPT\` per script (two commands when the head is
  -- clean); the hand-off removes the ones it meets further on.
  function o.trim(g)
    for _ = 1, ${LINE_DEFAULTS.ORDER_LEFTOVERS_PER_SCRIPT} do
      local head = redis.call('ZRANGE', g.lp, 0, 0)[1]
      if not head or string.sub(head, 1, 1) == '#' then
        g.ordered = head ~= nil
        return
      end
      if o.holderAt(g, head) then
        return
      end
      redis.call('ZREM', g.lp, head, '#' .. head)
    end
  end
  -- The order outlives the line's keys by \`ORDER_TTL_MARGIN_MS\`: a 0.12 instance extends the line, not the
  -- order, and an order that expired under a live line would lose its priorities. An order key that is
  -- gone (its last member removed) ends the order.
  function o.keep(g)
    local orderTtl = redis.call('PTTL', g.lp)
    if orderTtl == -2 then
      g.ordered = false
      return
    end
    local lineTtl = redis.call('PTTL', g.l)
    if lineTtl > 0 then
      local ttl = lineTtl + ${LINE_DEFAULTS.ORDER_TTL_MARGIN_MS}
      if orderTtl < ttl then
        redis.call('PEXPIRE', g.lp, ttl)
      end
    end
  end
  orderKit = o
  return o
end
local function setDeadline(g, member, deadline)
  redis.call('ZADD', g.ld, asScore(deadline), member)
  local ticket = redis.call('HGET', g.lm, 't:' .. member)
  if ticket and redis.call('HGET', LT, ticket) == g.name then
    redis.call('ZADD', LTD, asScore(deadline), ticket)
  end
end
local function dropEntry(g, member)
  if g.ordered then
    local seq = redis.call('ZSCORE', g.l, member)
    if seq then
      ordering().drop(g, seq)
    end
  end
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
-- Walks the line in the hand-off order — the line itself by sequence (FIFO), or, with an order, the
-- entries of priority 0 by sequence and then the order — and wakes the live entries whose stamp is due
-- among the first \`free\`. A paused group wakes no entry for the first time; the entries woken BEFORE the
-- pause are still checked (and woken again) when due: a job that waits in its queue through the pause
-- keeps its entry only by the renewals those checks bring, so without them it would lose its place after
-- \`windowMs\`. The pause is read only when an entry without a stamp would be woken. A walk looks at about
-- four times \`free\` entries at most (expired ones are removed as they are met), with or without an order.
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
  local live = 0
  -- One entry in the hand-off order: false if it had expired (removed here, never woken).
  local function visit(member, seq)
    local deadline = redis.call('ZSCORE', g.ld, member)
    if deadline and tonumber(deadline) <= now then
      -- Expired (more than one prune batch at once): never woken, removed here.
      dropEntry(g, member)
      expiredEntries = expiredEntries + 1
      return false
    end
    live = live + 1
    local notBefore, mode, interval = readStamp(g, member)
    if notBefore and now >= notBefore or not notBefore and not pausedLine(g) then
      if not deadline or tonumber(deadline) > cap then
        setDeadline(g, member, cap)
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
      woke[#woke + 1] = seq
      woke[#woke + 1] = stamp
    end
    return true
  end
  if not g.ordered then
    local start, rounds = 0, 0
    while live < free and rounds < 4 do
      rounds = rounds + 1
      local items = redis.call('ZRANGE', g.l, start, start + free - live - 1, 'WITHSCORES')
      if #items == 0 then
        break
      end
      local dropped = 0
      for i = 1, #items, 2 do
        if not visit(items[i], items[i + 1]) then
          dropped = dropped + 1
        end
      end
      start = start + #items / 2 - dropped
    end
    return woke
  end
  local o = ordering()
  local budget = 4 * free
  local leftovers = ${LINE_DEFAULTS.ORDER_LEFTOVERS_PER_SCRIPT}
  local seen = {}
  -- The entries of priority 0, by sequence: as many as the line holds beyond the order's priority members,
  -- read a window at a time (as without an order). A window whose sequences hold no \`#\` member is all of
  -- priority 0; otherwise every entry is checked against the order, and past a window of prioritized
  -- entries only, a search jumps to the next entry of priority 0 instead of reading the run. An entry
  -- visited by an earlier walk is passed over (the walk repeats after the order dropped leftovers).
  local function zeroWalk()
    local zeros = length - redis.call('ZCOUNT', g.lp, 1, MAXP)
    local position = 0
    while live < free and budget > 0 and zeros > 0 do
      local items = redis.call('ZRANGE', g.l, position, position + free - live - 1, 'WITHSCORES')
      if #items == 0 then
        break
      end
      local mixed = redis.call('ZCOUNT', g.lp, items[2], items[#items]) > 0
      local advanced, met = 0, false
      for i = 1, #items, 2 do
        if mixed and redis.call('ZSCORE', g.lp, o.key(items[i + 1])) then
          advanced = advanced + 1
        else
          met = true
          zeros = zeros - 1
          if seen[items[i]] then
            advanced = advanced + 1
          else
            budget = budget - 1
            seen[items[i]] = true
            if visit(items[i], items[i + 1]) then
              advanced = advanced + 1
            end
          end
        end
      end
      position = position + advanced
      if not met and zeros > 0 then
        local found = o.zeroFrom(g, position)
        if not found then
          break
        end
        position = found
      end
    end
  end
  zeroWalk()
  -- Then the order: by priority, FIFO within one. Members a 0.12 instance left behind are dropped on the
  -- way without spending the budget (up to \`ORDER_LEFTOVERS_PER_SCRIPT\` of them): they hid entries of
  -- priority 0 from the count above, so after dropping any the walk of those entries runs again — a free
  -- slot is never left to the next sweep because of them.
  local start = 0
  local stale = 0
  while live < free and budget > 0 do
    local items = redis.call('ZRANGE', g.lp, start, start + free - live - 1)
    if #items == 0 then
      break
    end
    local skipped, ended = 0, false
    for _, key in ipairs(items) do
      if string.sub(key, 1, 1) == '#' then
        -- The sequence members sort after every priority: the order ends here.
        ended = true
        break
      end
      local member = o.holderAt(g, key)
      if not member then
        if stale >= leftovers then
          ended = true
          break
        end
        -- Its entry was removed by a 0.12 instance: the members go, the next entry takes the place.
        redis.call('ZREM', g.lp, key, '#' .. key)
        stale = stale + 1
        skipped = skipped + 1
      else
        budget = budget - 1
        if not visit(member, asScore(tonumber(key))) then
          skipped = skipped + 1
        end
      end
    end
    if ended then
      break
    end
    start = start + #items - skipped
  end
  if stale > 0 and live < free and budget > 0 then
    zeroWalk()
  end
  return woke
end
-- Keeps the line keys and the index entry alive as long as the latest entry deadline, and the group's head in
-- the heads index current (every script that changes a line ends here). An empty line deletes its keys and
-- leaves both indexes at once. Expiries are only ever extended, and only by a call that set a
-- deadline (the second argument): a deadline that moved down leaves the keys alive a little longer, still
-- bounded by the deadline they were set to. Every call removes a batch of the prefix's expired index
-- members and ticket records. A line with an order keeps it past the line.
local function settle(g, deadline)
  prunePrefix()
  local head = redis.call('ZRANGE', g.l, 0, 0, 'WITHSCORES')
  if not head[2] then
    redis.call('DEL', g.l, g.ld, g.lp)
    g.ordered = false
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
  if g.ordered then
    -- A 0.12 instance extends the line's keys without the order: the order follows the line here. Once
    -- its last member is gone the line is FIFO again and costs what it cost without priorities.
    ordering().keep(g)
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
