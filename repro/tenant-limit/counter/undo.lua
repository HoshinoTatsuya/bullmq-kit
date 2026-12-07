-- BEFORE, over the limit: the counter's DECR that undoes the INCR, plus the bookkeeping.
-- KEYS: counter, over, events. ARGV: member.
redis.call('SREM', KEYS[2], ARGV[1])
redis.call('HINCRBY', KEYS[3], 'decr:undo', 1)
return redis.call('DECR', KEYS[1])
