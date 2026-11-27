import { Redis } from 'ioredis';
import { config } from './config.js';

const APP_KEY_PREFIX = 'sb:app:';
const COOLOFF_KEY = (ws: string) => `${APP_KEY_PREFIX}pigeon:cooloff:${ws}`;
const BUCKET_KEY = (ws: string) => `${APP_KEY_PREFIX}pigeon:bucket:${ws}`;
const OUTAGE_KEY = `${APP_KEY_PREFIX}pigeon:outage`;
const OUTAGE_COUNT_KEY = `${APP_KEY_PREFIX}pigeon:503count`;

// Slightly below Pigeon's 8-burst / 4-per-second limit so normal traffic never hits 429.
const BUCKET_CAPACITY = 6;
const BUCKET_REFILL_PER_SEC = 3.5;

const ACQUIRE_SLOT_LUA = `
local t = redis.call('TIME')
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local cooloffStr = redis.call('GET', KEYS[1])
if cooloffStr then
  local cooloff = tonumber(cooloffStr)
  if cooloff and cooloff > nowMs then
    return {0, cooloff - nowMs}
  end
end

local outageStr = redis.call('GET', KEYS[2])
if outageStr then
  local outage = tonumber(outageStr)
  if outage and outage > nowMs then
    return {0, outage - nowMs}
  end
end

local capacity = tonumber(ARGV[1])
local ratePerSec = tonumber(ARGV[2])
local data = redis.call('HMGET', KEYS[3], 'tokens', 'ts')
local tokens = tonumber(data[1])
local lastTs = tonumber(data[2])

if not tokens or not lastTs then
  tokens = capacity
  lastTs = nowMs
else
  local elapsed = math.max(0, (nowMs - lastTs) / 1000.0)
  tokens = math.min(capacity, tokens + elapsed * ratePerSec)
  lastTs = nowMs
end

if tokens < 1.0 then
  redis.call('HMSET', KEYS[3], 'tokens', tostring(tokens), 'ts', tostring(lastTs))
  redis.call('PEXPIRE', KEYS[3], 60000)
  local waitMs = math.ceil(((1.0 - tokens) / ratePerSec) * 1000)
  return {0, math.max(waitMs, 50)}
end

tokens = tokens - 1.0
redis.call('HMSET', KEYS[3], 'tokens', tostring(tokens), 'ts', tostring(lastTs))
redis.call('PEXPIRE', KEYS[3], 60000)
return {1, 0}
`;

const RECORD_COOLOFF_LUA = `
local t = redis.call('TIME')
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local waitMs = math.max(100, tonumber(ARGV[1]))
local target = nowMs + waitMs
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
if target > cur then
  redis.call('SET', KEYS[1], tostring(target), 'PX', waitMs + 1000)
end
redis.call('HMSET', KEYS[2], 'tokens', '0', 'ts', tostring(target))
redis.call('PEXPIRE', KEYS[2], 60000)
return target
`;

const RECORD_OUTAGE_LUA = `
local t = redis.call('TIME')
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local count = redis.call('INCR', KEYS[1])
redis.call('EXPIRE', KEYS[1], 10)
if count >= 2 then
  local exp = math.min(count - 2, 2)
  local waitMs = 1000 * (2 ^ exp)
  local target = nowMs + waitMs
  local cur = tonumber(redis.call('GET', KEYS[2]) or '0')
  if target > cur then
    redis.call('SET', KEYS[2], tostring(target), 'PX', waitMs + 1000)
  end
  return waitMs
end
return 0
`;

let redis: Redis | undefined;

/**
 * Connects to Redis on first use and returns the shared ioredis client.
 */
export function getRedis(): Redis {
  if (!redis) redis = new Redis(config.redisUrl, { lazyConnect: false, maxRetriesPerRequest: 2 });
  return redis;
}

/**
 * Checks per-workspace Retry-After cooloff, shared outage window, and workspace token bucket.
 */
export async function acquireSendSlot(workspace: string): Promise<{ ok: true } | { ok: false; waitMs: number }> {
  const r = getRedis();
  const res = (await r.eval(
    ACQUIRE_SLOT_LUA,
    3,
    COOLOFF_KEY(workspace),
    OUTAGE_KEY,
    BUCKET_KEY(workspace),
    String(BUCKET_CAPACITY),
    String(BUCKET_REFILL_PER_SEC)
  )) as [number, number];

  if (Number(res[0]) === 1) {
    return { ok: true };
  }
  return { ok: false, waitMs: Math.max(50, Number(res[1]) || 250) };
}

/**
 * Records a workspace Retry-After cooloff window in Redis and drains its local bucket.
 */
export async function recordCoolOff(workspace: string, waitMs: number): Promise<void> {
  const r = getRedis();
  await r.eval(RECORD_COOLOFF_LUA, 2, COOLOFF_KEY(workspace), BUCKET_KEY(workspace), String(Math.ceil(waitMs)));
}

/**
 * Tracks consecutive 503 responses in Redis and opens a short shared probe window during outages.
 */
export async function recordPigeon503(): Promise<number> {
  const r = getRedis();
  const waitMs = await r.eval(RECORD_OUTAGE_LUA, 2, OUTAGE_COUNT_KEY, OUTAGE_KEY);
  return Number(waitMs) || 0;
}

/**
 * Clears shared outage state after a successful send to Pigeon.
 */
export async function clearPigeonOutage(): Promise<void> {
  const r = getRedis();
  await r.del(OUTAGE_COUNT_KEY, OUTAGE_KEY);
}

/**
 * Deletes all application keys in Redis (sb:app:*) while preserving session keys.
 */
export async function resetAppDataRedis(): Promise<void> {
  const r = getRedis();
  let cursor = '0';
  do {
    const [nextCursor, keys] = await r.scan(cursor, 'MATCH', `${APP_KEY_PREFIX}*`, 'COUNT', 200);
    cursor = nextCursor;
    if (keys.length > 0) {
      await r.del(...keys);
    }
  } while (cursor !== '0');
}

export async function closeRedis(): Promise<void> {
  if (redis) {
    await redis.quit();
    redis = undefined;
  }
}
