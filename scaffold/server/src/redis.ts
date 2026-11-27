import { Redis } from 'ioredis';
import { config } from './config.js';
import type { WorkspaceMembership } from './db.js';

const APP_KEY_PREFIX = 'sb:app:';
const SESSION_KEY_PREFIX = 'sb:sess:';
const OIDC_TX_PREFIX = 'sb:oidc:tx:';
const RESET_EPOCH_KEY = 'sb:sys:reset_epoch';

const COOLOFF_KEY = (ws: string) => `${APP_KEY_PREFIX}pigeon:cooloff:${ws}`;
const BUCKET_KEY = (ws: string) => `${APP_KEY_PREFIX}pigeon:bucket:${ws}`;
const INFLIGHT_KEY = (ws: string) => `${APP_KEY_PREFIX}pigeon:inflight:${ws}`;
const OUTAGE_KEY = `${APP_KEY_PREFIX}pigeon:outage`;
const OUTAGE_COUNT_KEY = `${APP_KEY_PREFIX}pigeon:503count`;

const WS_SEQ_KEY = (ws: string) => `${APP_KEY_PREFIX}ws:seq:${ws}`;
const WS_LOG_KEY = (ws: string) => `${APP_KEY_PREFIX}ws:log:${ws}`;
const WS_CHANNEL_PREFIX = `${APP_KEY_PREFIX}ws:ch:`;
const WS_CHANNEL = (ws: string) => `${WS_CHANNEL_PREFIX}${ws}`;

// Safely below Pigeon's 8-burst / 4-per-second limit across all server instances.
const BUCKET_CAPACITY = 5;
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
local lockToken = ARGV[3]
local lockTtlMs = tonumber(ARGV[4])

local acquired = redis.call('SET', KEYS[4], lockToken, 'NX', 'PX', lockTtlMs)
if not acquired then
  return {0, 50}
end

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
  redis.call('DEL', KEYS[4])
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

const RELEASE_INFLIGHT_LUA = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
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

// Atomically increments workspace seq, appends the frame to the replay sorted set,
// and publishes it on the workspace pub/sub channel in exact seq order.
const PUBLISH_WS_EVENT_LUA = `
local seq = redis.call('INCR', KEYS[1])
local frame = string.sub(ARGV[1], 1, -2) .. ',"seq":' .. seq .. '}'
redis.call('ZADD', KEYS[2], seq, frame)
local count = redis.call('ZCARD', KEYS[2])
if count > 10000 then
  redis.call('ZREMRANGEBYRANK', KEYS[2], 0, count - 10001)
end
redis.call('PUBLISH', KEYS[3], frame)
return {seq, frame}
`;

let redis: Redis | undefined;
let subscriber: Redis | undefined;
let subscriberReady: Promise<void> | undefined;
const workspaceListeners = new Map<string, Set<(frame: string, seq: number) => void>>();

/**
 * Connects to Redis on first use and returns the shared ioredis command client.
 */
export function getRedis(): Redis {
  if (!redis) redis = new Redis(config.redisUrl, { lazyConnect: false, maxRetriesPerRequest: 2 });
  return redis;
}

/**
 * Initializes a single dedicated Redis Pub/Sub subscriber for workspace event fan-out.
 */
export async function ensureWsSubscriber(): Promise<void> {
  if (!subscriber) {
    subscriber = new Redis(config.redisUrl, { lazyConnect: false, maxRetriesPerRequest: null });
    subscriber.on('pmessage', (_pattern, channel, message) => {
      const workspace = channel.slice(WS_CHANNEL_PREFIX.length);
      const listeners = workspaceListeners.get(workspace);
      if (!listeners || listeners.size === 0) return;
      let seq = 0;
      try {
        const parsed = JSON.parse(message) as { seq?: number };
        if (typeof parsed.seq === 'number') seq = parsed.seq;
      } catch {
        return;
      }
      for (const listener of listeners) {
        listener(message, seq);
      }
    });
    subscriberReady = subscriber.psubscribe(`${WS_CHANNEL_PREFIX}*`).then(() => undefined);
  }
  await subscriberReady;
}

/**
 * Registers an in-process listener for live workspace WebSocket frames arriving via Redis Pub/Sub.
 */
export function addWorkspaceListener(
  workspace: string,
  listener: (frame: string, seq: number) => void
): () => void {
  let set = workspaceListeners.get(workspace);
  if (!set) {
    set = new Set();
    workspaceListeners.set(workspace, set);
  }
  set.add(listener);
  return () => {
    const current = workspaceListeners.get(workspace);
    if (!current) return;
    current.delete(listener);
    if (current.size === 0) workspaceListeners.delete(workspace);
  };
}

/**
 * Atomically allocates a monotonic per-workspace seq, buffers the frame, and publishes it to all instances.
 */
export async function publishWorkspaceEvent(
  workspace: string,
  payloadWithoutSeq: Record<string, unknown>
): Promise<{ seq: number; frame: string }> {
  const r = getRedis();
  const baseJson = JSON.stringify(payloadWithoutSeq);
  const res = (await r.eval(
    PUBLISH_WS_EVENT_LUA,
    3,
    WS_SEQ_KEY(workspace),
    WS_LOG_KEY(workspace),
    WS_CHANNEL(workspace),
    baseJson
  )) as [number, string];
  return { seq: Number(res[0]), frame: String(res[1]) };
}

/**
 * Reads buffered frames for a workspace with seq > afterSeq from Redis in ascending order.
 */
export async function getBufferedWorkspaceFramesAfter(workspace: string, afterSeq: number): Promise<string[]> {
  const r = getRedis();
  return r.zrangebyscore(WS_LOG_KEY(workspace), `(${afterSeq}`, '+inf');
}

/**
 * Returns the latest allocated WebSocket seq for a workspace (0 if none yet).
 */
export async function getLatestWorkspaceSeq(workspace: string): Promise<number> {
  const r = getRedis();
  const val = await r.get(WS_SEQ_KEY(workspace));
  return val ? Number(val) || 0 : 0;
}

/**
 * Checks per-workspace Retry-After cooloff, shared outage window, per-workspace in-flight mutex, and token bucket.
 */
export async function acquireSendSlot(
  workspace: string,
  lockToken: string
): Promise<{ ok: true } | { ok: false; waitMs: number }> {
  const r = getRedis();
  const res = (await r.eval(
    ACQUIRE_SLOT_LUA,
    4,
    COOLOFF_KEY(workspace),
    OUTAGE_KEY,
    BUCKET_KEY(workspace),
    INFLIGHT_KEY(workspace),
    String(BUCKET_CAPACITY),
    String(BUCKET_REFILL_PER_SEC),
    lockToken,
    '4500'
  )) as [number, number];

  if (Number(res[0]) === 1) {
    return { ok: true };
  }
  return { ok: false, waitMs: Math.max(50, Number(res[1]) || 250) };
}

/**
 * Releases the per-workspace in-flight send lock if still owned by lockToken.
 */
export async function releaseSendSlot(workspace: string, lockToken: string): Promise<void> {
  const r = getRedis();
  await r.eval(RELEASE_INFLIGHT_LUA, 1, INFLIGHT_KEY(workspace), lockToken);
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

export interface OidcTx {
  codeVerifier: string;
  nonce: string;
  cookieToken: string;
}

export async function saveOidcTx(state: string, tx: OidcTx): Promise<void> {
  const r = getRedis();
  await r.set(`${OIDC_TX_PREFIX}${state}`, JSON.stringify(tx), 'EX', 600);
}

export async function consumeOidcTx(state: string): Promise<OidcTx | null> {
  const r = getRedis();
  const key = `${OIDC_TX_PREFIX}${state}`;
  const raw = await r.getdel(key);
  if (!raw) return null;
  try {
    return JSON.parse(raw) as OidcTx;
  } catch {
    return null;
  }
}

export interface CachedSession {
  sub: string;
  name?: string;
  email?: string;
  workspaces: WorkspaceMembership[];
  expiresAtMs: number;
}

export async function cacheSession(sid: string, session: CachedSession, ttlSec: number): Promise<void> {
  const r = getRedis();
  await r.set(`${SESSION_KEY_PREFIX}${sid}`, JSON.stringify(session), 'EX', Math.max(1, ttlSec));
}

export async function getCachedSession(sid: string): Promise<CachedSession | null> {
  const r = getRedis();
  const raw = await r.get(`${SESSION_KEY_PREFIX}${sid}`);
  if (!raw) return null;
  try {
    return JSON.parse(raw) as CachedSession;
  } catch {
    return null;
  }
}

export async function deleteCachedSession(sid: string): Promise<void> {
  const r = getRedis();
  await r.del(`${SESSION_KEY_PREFIX}${sid}`);
}

/**
 * Increments and returns the cluster-wide reset epoch stored in Redis.
 */
export async function bumpResetEpoch(): Promise<number> {
  const r = getRedis();
  return r.incr(RESET_EPOCH_KEY);
}

/**
 * Reads the current cluster-wide reset epoch stored in Redis.
 */
export async function getClusterResetEpoch(): Promise<number> {
  const r = getRedis();
  const val = await r.get(RESET_EPOCH_KEY);
  return val ? Number(val) || 0 : 0;
}

/**
 * Deletes all application keys in Redis (sb:app:*) while preserving session and OIDC keys.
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
  await Promise.allSettled([
    redis ? redis.quit() : Promise.resolve(),
    subscriber ? subscriber.quit() : Promise.resolve(),
  ]);
  redis = undefined;
  subscriber = undefined;
  subscriberReady = undefined;
}
