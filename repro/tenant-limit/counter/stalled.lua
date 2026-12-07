-- BEFORE, the `stalled` handler: classify the stalled job, and release if the variant releases there.
-- The job had a slot to give back if a killed process (KEYS[1]) has it in holding (KEYS[2]) or in over
-- (KEYS[3]): its INCR has no DECR yet. Otherwise its INCR was already matched, or never happened (the
-- job was fetched and killed before or after its INCR/DECR pair), and a DECR frees a slot nobody held.
-- KEYS: dead, holding, over, counter, events. ARGV: jobId, '1' if this place releases.
local had = nil
for _, pid in ipairs(redis.call('SMEMBERS', KEYS[1])) do
  local member = pid .. ':' .. ARGV[1]
  if redis.call('SISMEMBER', KEYS[2], member) == 1 or redis.call('SISMEMBER', KEYS[3], member) == 1 then
    had = member
  end
end
redis.call('HINCRBY', KEYS[5], had and 'stalled:had-slot' or 'stalled:no-slot', 1)
if ARGV[2] == '1' then
  if had then
    -- This DECR matches that INCR: a second report of the same job would have nothing to give back.
    redis.call('SREM', KEYS[2], had)
    redis.call('SREM', KEYS[3], had)
  end
  redis.call('HINCRBY', KEYS[5], 'decr:stalled', 1)
  redis.call('DECR', KEYS[4])
end
return had and 1 or 0
