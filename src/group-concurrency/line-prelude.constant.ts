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
 * - The order (`~lp:`, since 0.13) exists only while the line holds an entry with a priority above 0. It
 *   is the hand-off order with priorities: a ZSET whose member is the entry's sequence as 17 digits
 *   followed by its holder, and whose score is the entry's priority, so `ZRANGE` gives priority first (0,
 *   then 1, 2, …) and FIFO within one priority (the zero-padded sequence sorts as a number). The first
 *   prioritized entry builds it from the line (`fill`, every other entry at 0); `settle` deletes it
 *   when a script removed or re-prioritized an entry and no priority above 0 is left. While it exists it
 *   mirrors every change this version makes to the line; a change made by a 0.12 instance (an entry
 *   entered, removed or moved to another holder) is found by `sync` (the sentinel member `~seen`
 *   holds the line's `__seq` at the last mirror, plus a count) or by a stale member met on a walk, and the
 *   order is rebuilt from the line, keeping the priority of every sequence it knew. An order left without
 *   its line (a 0.12 instance emptied the line, or the line expired before the order's margin) is deleted
 *   by the next script on the group.
 *
 * - The sequence is `max(last + 1, now · 1000)`: strictly increasing within a group, also across an
 *   emptied line (the floor outlives the line, see `settle`) and after the floor expired (the clock has
 *   passed it by then), so an `unpark` guarded by an old sequence can never match a newer entry of the
 *   same holder. It also dates the entry: the head's age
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
 *   while no group of the prefix is paused (`lineOf`). The wake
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
local SEEN = '~seen'
local expiredEntries = 0
local orderKit = nil
-- A group's keys and state. ONE EXISTS tells whether the group has a line, whether that line keeps a
-- priority order and whether any group of the prefix is paused (0.12 issued one EXISTS over the line):
-- EXISTS counts a key once per mention, so with the line named once, the order twice and the pauses four
-- times its reply is a bit set. \`lined\` — the line exists; \`ordered\` — it keeps a priority order;
-- \`reordered\` — this script removed an entry from the order or changed a priority, so \`settle\` checks
-- whether any priority above 0 is left; \`paused\` — the group's pause once known (false — none, without a
-- read while the prefix has no pause at all). An order without its line (a 0.12 instance emptied the
-- line, or the line expired within the order's margin) is deleted here.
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
    reordered = false,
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
-- defines none of them.
local function ordering()
  if orderKit then
    return orderKit
  end
  local o = {}
  function o.member(seq, holder)
    return string.format('%017.0f', tonumber(seq)) .. holder
  end
  function o.seen(g)
    redis.call('ZADD', g.lp, redis.call('HGET', g.lm, '__seq'), SEEN)
  end
  -- The order outlives the line's keys by \`ORDER_TTL_MARGIN_MS\`: a 0.12 instance extends the line, not the
  -- order, and an order that expired under a live line would be rebuilt without its priorities.
  function o.keep(g)
    local lineTtl = redis.call('PTTL', g.l)
    if lineTtl > 0 then
      local ttl = lineTtl + ${LINE_DEFAULTS.ORDER_TTL_MARGIN_MS}
      if redis.call('PTTL', g.lp) < ttl then
        redis.call('PEXPIRE', g.lp, ttl)
      end
    end
  end
  -- The order built from the line: every entry at the priority its sequence has in \`priorities\` (0 if
  -- none), the sentinel at the line's sequence floor; one ZADD per batch. The first prioritized entry of a
  -- line builds it with no priorities (every entry at 0; the caller then gives its own entry its
  -- priority). An empty line leaves no order. \`settle\` sets the order's expiry.
  function o.fill(g, priorities)
    redis.call('DEL', g.lp)
    g.reordered = true
    local entries = redis.call('ZRANGE', g.l, 0, -1, 'WITHSCORES')
    if #entries == 0 then
      g.ordered = false
      return
    end
    local batch = {}
    for i = 1, #entries, 2 do
      local key = string.format('%017.0f', tonumber(entries[i + 1]))
      batch[#batch + 1] = priorities[key] or 0
      batch[#batch + 1] = key .. entries[i]
      if #batch >= ${2 * LINE_DEFAULTS.ORDER_BUILD_BATCH} then
        redis.call('ZADD', g.lp, unpack(batch))
        batch = {}
      end
    end
    if #batch > 0 then
      redis.call('ZADD', g.lp, unpack(batch))
    end
    if not redis.call('HGET', g.lm, '__seq') then
      redis.call('HSET', g.lm, '__seq', asScore(tonumber(entries[#entries])))
    end
    o.seen(g)
    g.ordered = true
  end
  -- The order rebuilt from the line, keeping the priority of every sequence the old order knew (0 for an
  -- entry it did not know: entered by a 0.12 instance).
  function o.rebuild(g)
    local priorities = {}
    local items = redis.call('ZRANGE', g.lp, 0, -1, 'WITHSCORES')
    for i = 1, #items, 2 do
      if items[i] ~= SEEN then
        priorities[string.sub(items[i], 1, 17)] = items[i + 1]
      end
    end
    o.fill(g, priorities)
  end
  -- The order is in step with the line unless someone else changed the line: an entry entered moved
  -- \`__seq\` past the sentinel, an entry removed made the counts differ (a move to another holder is found
  -- as a stale member by \`rank\` and \`handOff\`).
  function o.sync(g)
    local length = redis.call('ZCARD', g.l)
    if length == 0 then
      redis.call('DEL', g.lp)
      g.ordered = false
      return
    end
    local seen = redis.call('ZSCORE', g.lp, SEEN)
    local last = redis.call('HGET', g.lm, '__seq')
    if seen and last and tonumber(seen) == tonumber(last) and redis.call('ZCARD', g.lp) == length + 1 then
      return
    end
    o.rebuild(g)
  end
  -- An entry's place in the order (0-based), nil if the holder has no entry.
  function o.rank(g, holder)
    local seq = redis.call('ZSCORE', g.l, holder)
    if not seq then
      return nil
    end
    local member = o.member(seq, holder)
    local rank = redis.call('ZRANK', g.lp, member)
    if not rank then
      o.rebuild(g)
      rank = redis.call('ZRANK', g.lp, member)
    end
    return rank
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
      redis.call('ZREM', g.lp, ordering().member(seq, member))
    end
    g.reordered = true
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
-- Walks the line in the hand-off order — the line itself by sequence (FIFO), or the priority order — and
-- wakes the live entries whose stamp is due among the first \`free\`. A paused group wakes no entry for the
-- first time; the entries woken BEFORE the pause are still checked (and woken again) when due: a job that
-- waits in its queue through the pause keeps its entry only by the renewals those checks bring, so without
-- them it would lose its place after \`windowMs\`. The pause is read only when an entry without a stamp
-- would be woken.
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
  local ordered = g.ordered
  local width = 2
  if ordered then
    width = 1
  end
  local start, live, rounds, stale, ended = 0, 0, 0, false, false
  while live < free and rounds < 4 and not ended do
    rounds = rounds + 1
    local items
    if ordered then
      items = redis.call('ZRANGE', g.lp, start, start + free - live - 1)
    else
      items = redis.call('ZRANGE', g.l, start, start + free - live - 1, 'WITHSCORES')
    end
    if #items == 0 then
      break
    end
    local dropped = 0
    for i = 1, #items, width do
      local member, seq = items[i], items[i + 1]
      local skip = false
      if ordered then
        if member == SEEN then
          -- The sentinel sorts after every priority: the order ends here.
          ended = true
          break
        end
        local key = string.sub(member, 1, 17)
        member = string.sub(member, 18)
        seq = redis.call('ZSCORE', g.l, member)
        if not seq or tonumber(seq) ~= tonumber(key) then
          -- Left or moved by a 0.12 instance: skipped here, the order is rebuilt below.
          stale, skip = true, true
        end
      end
      if not skip then
        local deadline = redis.call('ZSCORE', g.ld, member)
        if deadline and tonumber(deadline) <= now then
          -- Expired (more than one prune batch at once): never woken, removed here.
          dropEntry(g, member)
          expiredEntries = expiredEntries + 1
          dropped = dropped + 1
        else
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
        end
      end
    end
    start = start + #items / width - dropped
  end
  if stale then
    ordering().rebuild(g)
  end
  return woke
end
-- Keeps the line keys and the index entry alive as long as the latest entry deadline, and the group's head in
-- the heads index current (every script that changes a line ends here). An empty line deletes its keys and
-- leaves both indexes at once. Expiries are only ever extended, and only by a call that set a
-- deadline (the second argument): a deadline that moved down leaves the keys alive a little longer, still
-- bounded by the deadline they were set to. Every call removes a batch of the prefix's expired index
-- members and ticket records. A line with an order drops it once no priority above 0 is left (checked only
-- after this script removed an entry or changed a priority), and otherwise keeps it past the line.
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
    if g.reordered and redis.call('ZCOUNT', g.lp, 1, ${LINE_DEFAULTS.MAX_PRIORITY}) == 0 then
      -- No priority above 0 is left: the line is FIFO again and costs what it cost without priorities.
      redis.call('DEL', g.lp)
      g.ordered = false
    else
      -- A 0.12 instance extends the line's keys without the order: the order follows the line here.
      ordering().keep(g)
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
