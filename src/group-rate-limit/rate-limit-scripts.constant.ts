/**
 * The group token bucket script. Time is the Redis server `TIME` (replica clocks
 * drift). The state is a hash `{tokens, ts}`; the key TTL is the time to fully
 * refill the bucket: an expired key is exactly a full bucket, and the key space
 * from external input (tenant, host) does not accumulate.
 *
 * KEYS[1] — the group bucket. ARGV: capacity (an integer > 0), window ms (a capacity's worth of
 * tokens is poured in per window), how many to take (an integer > 0, no more than the capacity).
 * Reply `{code, retryAfterMs, tokensLeft}`: code 1 — taken, 0 — not enough tokens;
 * retryAfterMs with 0 is EXACTLY in how many ms there will be enough tokens (without other
 * takers), otherwise -1.
 */
export const RATE_LIMIT_SCRIPTS = {
  take: `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + tonumber(t[2]) / 1000
local capacity = tonumber(ARGV[1])
local windowMs = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local rate = capacity / windowMs
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if not tokens or not ts then
  tokens = capacity
  ts = now
end
if now > ts then
  tokens = math.min(capacity, tokens + (now - ts) * rate)
  ts = now
end
local ok = 0
local wait = -1
if tokens >= cost then
  tokens = tokens - cost
  ok = 1
else
  wait = math.ceil((cost - tokens) / rate)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(ts))
redis.call('PEXPIRE', KEYS[1], math.max(1, math.ceil((capacity - tokens) / rate)))
return {ok, wait, tostring(tokens)}
`,
} as const;
