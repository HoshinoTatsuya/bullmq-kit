-- BEFORE, a release from one of the places a variant uses (finally, failed, retry), plus the
-- bookkeeping. `finally` also ends the attempt's holding, whether or not the variant releases there.
-- KEYS: counter, holding, events. ARGV: member ('' for none), source, '1' if this place releases.
if ARGV[1] ~= '' then
  redis.call('SREM', KEYS[2], ARGV[1])
end
if ARGV[3] == '1' then
  redis.call('HINCRBY', KEYS[3], 'decr:' .. ARGV[2], 1)
  return redis.call('DECR', KEYS[1])
end
return false
