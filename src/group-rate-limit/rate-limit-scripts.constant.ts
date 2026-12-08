/**
 * The group token bucket script. Time is the Redis server `TIME` (replica clocks
 * drift). The state is a hash `{tokens, tus, ts}`; the key TTL is the time to fully
 * refill the bucket: an expired key is exactly a full bucket, and the key space
 * from external input (tenant, host) does not accumulate.
 *
 * Time is kept in integer MICROSECONDS (`tus`, exact in a double until 2^53 µs, the year 2255),
 * and numbers are stored with `%.17g`, which round-trips a double exactly. With milliseconds plus a
 * fraction stored by `tostring` (14 significant digits) a take exactly `retryAfterMs` later was
 * refused about once in 50 times with `wait = 1`. `ts` (ms) is still written and read for
 * replicas on an older version during a rolling update: the newer of the two is used.
 * A refusal writes nothing: it means tokens < cost <= capacity, so the refill was not clipped,
 * and the stored state predicts the same future (and the same TTL) as a rewritten one.
 * A take is granted within `capacity × 1e-12` of the cost: the rounding error of the refill,
 * so that the exact hint is never answered with one more millisecond.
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
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local capacity = tonumber(ARGV[1])
local windowMs = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local perUs = capacity / (windowMs * 1000)
local state = redis.call('HMGET', KEYS[1], 'tokens', 'tus', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
local legacy = tonumber(state[3])
if legacy and (not ts or legacy * 1000 > ts) then
  ts = math.floor(legacy * 1000)
end
if not tokens or not ts then
  tokens = capacity
  ts = now
end
if now > ts then
  tokens = math.min(capacity, tokens + (now - ts) * perUs)
  ts = now
end
if tokens >= cost - capacity * 1e-12 then
  tokens = math.max(0, tokens - cost)
  redis.call('HSET', KEYS[1], 'tokens', string.format('%.17g', tokens), 'tus', string.format('%.0f', ts),
    'ts', string.format('%.17g', ts / 1000))
  redis.call('PEXPIRE', KEYS[1], math.max(1, math.ceil((capacity - tokens) / (perUs * 1000))))
  return {1, -1, string.format('%.17g', tokens)}
end
return {0, math.max(1, math.ceil((cost - tokens) / (perUs * 1000))), string.format('%.17g', tokens)}
`,
} as const;
