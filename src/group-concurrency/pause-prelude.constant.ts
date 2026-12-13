/**
 * The pause helpers, after `PRELUDE` in the scripts that read a group's pause. Kept apart so that a script
 * that does not read a pause does not define them: every function a script defines costs it time on every
 * call (Lua creates the closure each time the script runs).
 */
export const PAUSE_PRELUDE = `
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
`;
