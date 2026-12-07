-- BEFORE, the counter's INCR, plus the measurement's bookkeeping in the same script, so that a kill
-- cannot land between them. The limiter itself is only the INCR; everything else is recorded for the
-- report and read by nothing that decides.
-- KEYS: counter, holding, over, events. ARGV: member (<pid>:<jobId>), limit.
-- holding: members that took a slot and have not reached `finally`; over: members whose INCR went over
-- the limit and has not been undone yet. Both mean "this attempt has an INCR with no DECR yet".
local n = redis.call('INCR', KEYS[1])
if n <= tonumber(ARGV[2]) then
  redis.call('SADD', KEYS[2], ARGV[1])
  redis.call('HINCRBY', KEYS[4], 'incr:admitted', 1)
else
  redis.call('SADD', KEYS[3], ARGV[1])
  redis.call('HINCRBY', KEYS[4], 'incr:over-limit', 1)
end
return n
