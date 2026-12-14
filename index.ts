import { createHash, randomUUID } from 'node:crypto';
import { encode } from './json.js';
import { createRemote } from './remote.js';

export type Key = readonly [string, ...(string | number | boolean | null)[]];
export type CacheDriver = 'memory' | 'valkey' | 'redis' | 'none';
type Operation = 'connection' | 'read' | 'fill' | 'invalidate';
type Loader<T> = (signal: AbortSignal) => T | PromiseLike<T>;
export type CacheOptions = {
  app: string;
  environment: string;
  /** Stable, non-secret identifier for the source, such as "orders-db" or "catalog-api". */
  sourceId: string;
  driver?: CacheDriver;
  redisUrl?: string;
  maxEntries?: number;
  maxValueBytes?: number;
  /** Maximum concurrent callers, including callers waiting on a shared load. */
  maxPending?: number;
  /** Deadline for a loader in milliseconds. Forward its signal to cancellable work. */
  loadTimeoutMs?: number;
  /** Check decoded cache hits before returning them to the caller. */
  validate?: (key: Key, value: unknown) => boolean;
  onError?: (operation: Operation) => void;
};
type Entry = { data: string; until: number };
const digest = (s: string) => createHash('sha256').update(s).digest('hex');

function snapshotKey(parts: Key) {
  if (!Array.isArray(parts) || !parts.length || parts.length > 64) throw Error('Invalid cache key');
  const snapshot: [string, ...Key[number][]] = [''];
  for (let i = 0; i < parts.length; i++) {
    const x: unknown = Object.getOwnPropertyDescriptor(parts, i)?.value;
    if (x !== null && typeof x !== 'string' && typeof x !== 'boolean' &&
        !(typeof x === 'number' && Number.isFinite(x))) throw Error('Invalid cache key');
    if (i === 0 && (typeof x !== 'string' || !x)) throw Error('Invalid cache key');
    snapshot[i] = x;
  }
  const text = encode(snapshot, 4096);
  if (!text) throw Error('Invalid or oversized cache key');
  return { text, snapshot };
}

export function createCache(options: CacheOptions) {
  const { app, environment, sourceId, driver = 'memory', maxEntries = 256, maxPending = 256,
          maxValueBytes = 65536, loadTimeoutMs = 15000, redisUrl, validate, onError } = options;
  if (![app, environment].every(s => typeof s === 'string' && /^[a-zA-Z0-9_-]{1,64}$/.test(s)) ||
      typeof sourceId !== 'string' || !sourceId.trim()) throw Error('Provide app, environment and sourceId');
  if (!['memory', 'none', 'valkey', 'redis'].includes(driver)) throw Error('Unknown cache driver');
  if (![maxEntries, maxValueBytes, maxPending, loadTimeoutMs].every(n => Number.isSafeInteger(n) && n > 0) ||
      loadTimeoutMs > 2147483647) throw Error('Invalid cache bounds');
  const prefix = `read:v1:${environment}:${app}:${digest(sourceId)}:`;
  const memory = new Map<string, Entry>();
  const pending = new Map<string, Promise<unknown>>();
  const loaders = new Set<AbortController>();
  const stats = { hits: 0, loads: 0, joined: 0, skipped: 0, errors: 0, pending: 0 };
  let invalidations = 0;
  let closed = false;
  const remote = driver === 'valkey' || driver === 'redis'
    ? createRemote(redisUrl, () => report('connection')) : undefined;

  const reporting = new Set<Operation>();
  async function report(op: Operation) {
    stats.errors++;
    if (!onError || reporting.has(op)) return;
    reporting.add(op);
    try { await onError(op); }
    catch { /* Diagnostics must not break a read. */ }
    finally { reporting.delete(op); }
  }

  function ensureOpen() {
    if (closed) throw Error('Cache closed');
  }

  async function runLoader<T>(load: Loader<T>): Promise<T> {
    ensureOpen();
    if (loaders.size >= maxPending) throw Error('Cache loader capacity exceeded');
    const controller = new AbortController();
    loaders.add(controller);
    const { signal } = controller;
    const aborted = new Promise<never>((_, reject) => {
      signal.addEventListener('abort', () => reject(signal.reason), {once:true});
    });
    const deadline = performance.now() + loadTimeoutMs;
    const expire = () => controller.abort(Error('Cache loader timed out'));
    const timer = setTimeout(expire, loadTimeoutMs);
    stats.loads++;
    // Keep the permit until the work actually settles, even if the caller times out.
    const work = Promise.resolve().then(() => {
      signal.throwIfAborted();
      return load(signal);
    }).finally(() => loaders.delete(controller));
    try {
      const result = await Promise.race([work, aborted]);
      // A synchronous loader can hold the event loop past the timer.
      if (performance.now() >= deadline) expire();
      signal.throwIfAborted();
      return result;
    }
    finally { clearTimeout(timer); }
  }

  function decode<T>(parts: Key, text: string): T {
    if (Buffer.byteLength(text) > maxValueBytes) throw Error('Cache value too large');
    const result: unknown = JSON.parse(text);
    if (validate && validate(parts, result) !== true) throw Error('Invalid cache value');
    ensureOpen();
    stats.hits++;
    return result as T;
  }

  async function readMemory<T>(key: string, parts: Key, ttl: number, load: Loader<T>): Promise<T> {
    const item = memory.get(key);
    if (item) {
      memory.delete(key);
      if (item.until > Date.now()) {
        try {
          const result = decode<T>(parts, item.data);
          memory.set(key, item);
          return result;
        } catch { report('read'); }
      }
    }
    const current = pending.get(key);
    if (current) { stats.joined++; return current as Promise<T>; }
    const task = runLoader(load);
    pending.set(key, task);
    try {
      const result = await task;
      if (pending.get(key) === task) {
        const data = encode(result, maxValueBytes);
        if (!data) stats.skipped++;
        else {
          if (memory.size >= maxEntries) memory.delete(memory.keys().next().value!);
          memory.set(key, { data, until: Date.now() + ttl * 1000 });
        }
      }
      return result;
    } finally {
      if (pending.get(key) === task) pending.delete(key);
    }
  }

  async function readRemote<T>(key: string, parts: Key, ttl: number, load: Loader<T>): Promise<T> {
    // A successful DEL on another worker must prevent *new* callers from
    // joining an old load. Only share the reservation Redis still observes.
    const token = '!' + randomUUID();
    let value: unknown;
    try {
      value = await remote!.read(key, token, maxValueBytes);
      ensureOpen();
      if (typeof value === 'string' && !value.startsWith('!')) return decode<T>(parts, value);
    } catch {
      if (!closed) report('read');
    }
    ensureOpen();
    if (value !== token) {
      if (typeof value === 'string' && value.startsWith('!')) {
        const current = pending.get(key + value);
        if (current) { stats.joined++; return current as Promise<T>; }
      }
      if (value === -1) stats.skipped++;
      return runLoader(load);
    }
    const task = runLoader(load);
    pending.set(key + token, task);
    let data = '';
    try {
      const result = await task;
      data = encode(result, maxValueBytes);
      if (!data) stats.skipped++;
      return result;
    } finally {
      if (!closed) {
        try { await remote!.finish(key, token, data, ttl); }
        catch { report('fill'); }
      }
      // Earlier reservation checks can still be in transit until finish replies.
      pending.delete(key + token);
    }
  }

  return {
    /** TTL is in seconds. Excess requests and loader failures reject the read. */
    async getOrLoad<T>(parts: Key, ttlSeconds: number, load: Loader<T>): Promise<T> {
      ensureOpen();
      if (stats.pending >= maxPending) throw Error('Cache request capacity exceeded');
      stats.pending++;
      try {
        if (driver === 'none') return await runLoader(load);
        if (!Number.isInteger(ttlSeconds) || ttlSeconds < 1 || ttlSeconds > 86400) throw Error('TTL must be 1–86400 seconds');
        const { text, snapshot } = snapshotKey(parts);
        const key = prefix + digest(text);
        if (!remote) return await readMemory(key, snapshot, ttlSeconds, load);
        await Promise.resolve();
        ensureOpen();
        return await readRemote(key, snapshot, ttlSeconds, load);
      } finally { stats.pending--; }
    },
    /** False means deletion was not confirmed and stale results may last until expiry. */
    async invalidate(parts: Key): Promise<boolean> {
      if (closed) return false;
      const key = prefix + digest(snapshotKey(parts).text);
      if (!remote) {
        pending.delete(key);
        memory.delete(key);
        return true;
      }
      // Reads at capacity must not starve invalidations.
      if (invalidations >= maxPending) { report('invalidate'); return false; }
      invalidations++;
      try { await remote.invalidate(key); return true; }
      catch { report('invalidate'); return false; }
      finally { invalidations--; }
    },
    stats: () => ({ ...stats, activeLoads: loaders.size, circuitOpen: remote?.circuitOpen() ?? false }),
    close() {
      if (closed) return;
      closed = true;
      remote?.close();
      pending.clear();
      memory.clear();
      for (const controller of loaders) controller.abort(Error('Cache closed'));
    }
  };
}
