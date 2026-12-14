import { createHash, randomUUID } from 'node:crypto';
import { Redis } from 'ioredis';

export type Key = readonly [string, ...(string | number | boolean | null)[]];
export type CacheDriver = 'memory' | 'valkey' | 'redis' | 'none';
export type CacheOptions = {
  app: string;
  environment: string;
  /** Stable, non-secret identifier for the source, such as "orders-db" or "catalog-api". */
  sourceId: string;
  driver?: CacheDriver;
  redisUrl?: string;
  maxEntries?: number;
  maxValueBytes?: number;
  onError?: (operation: 'connection' | 'read' | 'fill' | 'invalidate') => void;
};
type Entry = { data: string; until: number };
const digest = (s: string) => createHash('sha256').update(s).digest('hex');

// A miss reserves the key briefly. DEL after a commit also cancels an older fill.
// A different process seeing the reservation may read directly, but cannot overwrite it.
const acquire = `
local v = redis.call('GET', KEYS[1])
if v then return v end
redis.call('SET', KEYS[1], ARGV[1], 'PX', 15000)
return ARGV[1]`;
const finish = `
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if ARGV[2] == '' then return redis.call('DEL', KEYS[1]) end
return redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])`;

// Preserve loader result types by skipping values that cannot round-trip as plain JSON.
function encode(value: unknown, limit: number) {
  try {
    const text = JSON.stringify(value, function (k, v) {
      const x = this[k];
      if (x === null || typeof x === 'string' || typeof x === 'boolean' ||
          (typeof x === 'number' && Number.isFinite(x) && !Object.is(x, -0)) ||
          (typeof x === 'object' && (Array.isArray(x) || Object.getPrototypeOf(x) === Object.prototype) && x === v)) return v;
      throw Error('Unsupported cache value');
    });
    return Buffer.byteLength(text) <= limit ? text : '';
  } catch { return ''; }
}

export function createCache(options: CacheOptions) {
  const { app, environment, sourceId, driver = 'memory', maxEntries = 256,
          maxValueBytes = 65536, redisUrl, onError } = options;
  if (![app, environment].every(s => typeof s === 'string' && /^[a-zA-Z0-9_-]{1,64}$/.test(s)) ||
      typeof sourceId !== 'string' || !sourceId.trim()) throw Error('Provide app, environment and sourceId');
  if (!['memory', 'none', 'valkey', 'redis'].includes(driver)) throw Error('Unknown cache driver');
  if (![maxEntries, maxValueBytes].every(n => Number.isSafeInteger(n) && n > 0)) throw Error('Invalid cache bounds');
  const remote = driver === 'valkey' || driver === 'redis';
  if (remote && !redisUrl?.trim()) throw Error('Provide redisUrl for Redis or Valkey');
  const prefix = `read:v1:${environment}:${app}:${digest(sourceId)}:`;
  const makeKey = (parts: Key) => {
    if (!Array.isArray(parts) || !parts[0] || typeof parts[0] !== 'string' ||
        Array.from(parts).some(x => x !== null && typeof x !== 'string' && typeof x !== 'boolean' &&
          !(typeof x === 'number' && Number.isFinite(x)))) throw Error('Invalid cache key');
    return prefix + digest(JSON.stringify(parts));
  };
  const memory = new Map<string, Entry>();
  const pending = new Map<string, Promise<unknown>>();
  const stats = { hits: 0, loads: 0, joined: 0, skipped: 0, errors: 0 };
  function report(op: Parameters<NonNullable<CacheOptions['onError']>>[0]) {
    stats.errors++;
    try { onError?.(op); } catch { /* diagnostics must not break a read */ }
  }
  let client: Redis | undefined;
  let opening: Promise<Redis> | undefined;
  async function connect() {
    if (client?.status === 'ready') return client;
    if (opening) return opening;
    if (client && client.status !== 'end') throw Error('Remote cache unavailable');
    const c = client = new Redis(redisUrl!, {
      lazyConnect: true, connectTimeout: 500, commandTimeout: 250,
      enableOfflineQueue: false, autoResendUnfulfilledCommands: false,
      maxRetriesPerRequest: 0, retryStrategy: n => Math.min(n * 250, 5000)
    });
    c.on('error', () => report('connection'));
    opening = c.connect().then(() => c).finally(() => { opening = undefined; });
    return opening;
  }

  async function fetchValue<T>(key: string, ttl: number, load: () => T | PromiseLike<T>, active: () => boolean): Promise<T> {
    const token = remote ? '!' + randomUUID() : '';
    let owner: Redis | undefined;
    try {
      let text: string | undefined;
      if (remote) {
        const c = await connect();
        if (active()) {
          const v = await c.eval(acquire, 1, key, token);
          if (v === token) owner = c;
          else if (typeof v === 'string' && !v.startsWith('!')) text = v;
        }
      } else {
        const item = memory.get(key);
        memory.delete(key);
        if (item && item.until > Date.now()) {
          memory.set(key, item);
          text = item.data;
        }
      }
      if (text !== undefined) {
        const result = JSON.parse(text);
        stats.hits++;
        return result;
      }
    } catch { report('read'); }
    stats.loads++;
    let data = '';
    try {
      const result = await load();
      if (active() && (owner || driver === 'memory')) {
        data = encode(result, maxValueBytes);
        if (!data) stats.skipped++;
        else if (driver === 'memory') {
          if (memory.size >= maxEntries) memory.delete(memory.keys().next().value!);
          memory.set(key, { data, until: Date.now() + ttl * 1000 });
        }
      }
      return result;
    } finally {
      if (owner) {
        try { await owner.eval(finish, 1, key, token, data, String(ttl)); }
        catch { report('fill'); }
      }
    }
  }
  return {
    /** Reuse one result per key. TTL is in seconds. Loader failures propagate. */
    async getOrLoad<T>(parts: Key, ttlSeconds: number, load: () => T | PromiseLike<T>): Promise<T> {
      if (driver === 'none') { stats.loads++; return load(); }
      if (!Number.isInteger(ttlSeconds) || ttlSeconds < 1 || ttlSeconds > 86400) throw Error('TTL must be 1–86400 seconds');
      const key = makeKey(parts);
      const p = pending.get(key);
      if (p) { stats.joined++; return (await p) as T; }
      const task: Promise<T> = Promise.resolve().then(() => fetchValue(key, ttlSeconds, load, () => pending.get(key) === task));
      pending.set(key, task);
      try { return await task; }
      finally { if (pending.get(key) === task) pending.delete(key); }
    },
    /** Call after a successful change to the source. False means deletion failed and stale results may last until expiry. */
    async invalidate(parts: Key): Promise<boolean> {
      const key = makeKey(parts);
      pending.delete(key);
      memory.delete(key);
      if (remote) {
        try { await (await connect()).del(key); }
        catch { report('invalidate'); return false; }
      }
      return true;
    },
    stats: () => ({ ...stats }),
    close() { client?.disconnect(); pending.clear(); memory.clear(); }
  };
}
