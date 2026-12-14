import { createHash, randomUUID } from 'node:crypto';
import { encode } from './json.js';
import { createRemote } from './remote.js';

/** @typedef {readonly [string, ...(string | number | boolean | null)[]]} Key */
/** @typedef {'memory' | 'valkey' | 'redis' | 'none'} CacheDriver */

/**
 * @typedef {object} CacheOptions
 * @property {string} app Application namespace.
 * @property {string} environment Deployment namespace.
 * @property {string} sourceId Stable, non-secret identifier for the source.
 * @property {CacheDriver} [driver='memory'] Cache backend.
 * @property {string} [redisUrl] Redis or Valkey URL. Use TLS outside loopback.
 * @property {number} [maxEntries=256] Maximum number of completed memory entries.
 * @property {number} [maxValueBytes=65536] Maximum UTF-8 size of a cached JSON value.
 * @property {number} [maxPending=256] Maximum concurrent reads, including callers sharing a load.
 * @property {number} [loadTimeoutMs=15000] Time allowed for a loader, in milliseconds.
 * @property {(key: Key, value: unknown) => boolean} [validate] Check decoded hits before returning them.
 * @property {(operation: 'connection' | 'read' | 'fill' | 'invalidate') => void} [onError] Report cache failures.
 */

/** @param {string} s */
const digest = s => createHash('sha256').update(s).digest('hex');

/** @param {Key} parts */
function snapshotKey(parts) {
  if (!Array.isArray(parts) || !parts.length || parts.length > 64) throw Error('Invalid cache key');
  /** @type {[string, ...Key[number][]]} */
  const snapshot = [''];
  for (let i = 0; i < parts.length; i++) {
    /** @type {unknown} */
    const x = Object.getOwnPropertyDescriptor(parts, i)?.value;
    if (x !== null && typeof x !== 'string' && typeof x !== 'boolean' &&
        !(typeof x === 'number' && Number.isFinite(x))) throw Error('Invalid cache key');
    if (i === 0 && (typeof x !== 'string' || !x)) throw Error('Invalid cache key');
    snapshot[i] = x;
  }
  const text = encode(snapshot, 4096);
  if (!text) throw Error('Invalid or oversized cache key');
  return { text, snapshot };
}

/**
 * Create one long-lived cache per data source. Include tenant and visibility
 * boundaries in each key and authorize the caller before reading.
 * @param {CacheOptions} options
 */
export function createCache(options) {
  const { app, environment, sourceId, driver = 'memory', maxEntries = 256, maxPending = 256,
          maxValueBytes = 65536, loadTimeoutMs = 15000, redisUrl, validate, onError } = options;
  if (![app, environment].every(s => typeof s === 'string' && /^[a-zA-Z0-9_-]{1,64}$/.test(s)) ||
      typeof sourceId !== 'string' || !sourceId.trim()) throw Error('Provide app, environment and sourceId');
  if (!['memory', 'none', 'valkey', 'redis'].includes(driver)) throw Error('Unknown cache driver');
  if (![maxEntries, maxValueBytes, maxPending, loadTimeoutMs].every(n => Number.isSafeInteger(n) && n > 0) ||
      loadTimeoutMs > 2147483647) throw Error('Invalid cache bounds');
  const prefix = `read:v1:${environment}:${app}:${digest(sourceId)}:`;
  /** @type {Map<string, {data: string, until: number}>} */
  const memory = new Map();
  /** @type {Map<string, Promise<unknown>>} */
  const pending = new Map();
  /** @type {Set<AbortController>} */
  const loaders = new Set();
  const stats = { hits: 0, loads: 0, joined: 0, skipped: 0, errors: 0, pending: 0 };
  let invalidations = 0;
  let closed = false;
  const remote = driver === 'valkey' || driver === 'redis'
    ? createRemote(redisUrl, () => report('connection')) : undefined;

  /** @typedef {Parameters<NonNullable<CacheOptions['onError']>>[0]} Operation */
  /** @type {Set<Operation>} */
  const reporting = new Set();
  /** @param {Operation} op */
  async function report(op) {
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

  /**
   * @template T
   * @param {(signal: AbortSignal) => T | PromiseLike<T>} load
   * @returns {Promise<T>}
   */
  async function runLoader(load) {
    ensureOpen();
    if (loaders.size >= maxPending) throw Error('Cache loader capacity exceeded');
    const controller = new AbortController();
    loaders.add(controller);
    const { signal } = controller;
    /** @type {Promise<never>} */
    const aborted = new Promise((_, reject) => {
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

  /**
   * @param {Key} parts
   * @param {string} text
   * @returns {unknown}
   */
  function decode(parts, text) {
    if (Buffer.byteLength(text) > maxValueBytes) throw Error('Cache value too large');
    const result = JSON.parse(text);
    if (validate && validate(parts, result) !== true) throw Error('Invalid cache value');
    ensureOpen();
    stats.hits++;
    return result;
  }

  /**
   * @template T
   * @param {string} key
   * @param {Key} parts
   * @param {number} ttl
   * @param {(signal: AbortSignal) => T | PromiseLike<T>} load
   * @returns {Promise<T>}
   */
  async function readMemory(key, parts, ttl, load) {
    const item = memory.get(key);
    if (item) {
      memory.delete(key);
      if (item.until > Date.now()) {
        try {
          const result = /** @type {T} */ (decode(parts, item.data));
          memory.set(key, item);
          return result;
        } catch { report('read'); }
      }
    }
    const current = pending.get(key);
    if (current) { stats.joined++; return /** @type {Promise<T>} */ (current); }
    const task = runLoader(load);
    pending.set(key, task);
    try {
      const result = await task;
      if (pending.get(key) === task) {
        const data = encode(result, maxValueBytes);
        if (!data) stats.skipped++;
        else {
          if (memory.size >= maxEntries) {
            const oldest = memory.keys().next();
            if (!oldest.done) memory.delete(oldest.value);
          }
          memory.set(key, { data, until: Date.now() + ttl * 1000 });
        }
      }
      return result;
    } finally {
      if (pending.get(key) === task) pending.delete(key);
    }
  }

  /**
   * @template T
   * @param {ReturnType<typeof createRemote>} remote
   * @param {string} key
   * @param {Key} parts
   * @param {number} ttl
   * @param {(signal: AbortSignal) => T | PromiseLike<T>} load
   * @returns {Promise<T>}
   */
  async function readRemote(remote, key, parts, ttl, load) {
    // A successful DEL on another worker must prevent *new* callers from
    // joining an old load. Only share the reservation Redis still observes.
    const token = '!' + randomUUID();
    /** @type {unknown} */
    let value;
    try {
      value = await remote.read(key, token, maxValueBytes);
      ensureOpen();
      if (typeof value === 'string' && !value.startsWith('!')) return /** @type {T} */ (decode(parts, value));
    } catch {
      if (!closed) report('read');
    }
    ensureOpen();
    if (value !== token) {
      if (typeof value === 'string' && value.startsWith('!')) {
        const current = pending.get(key + value);
        if (current) { stats.joined++; return /** @type {Promise<T>} */ (current); }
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
        try { await remote.finish(key, token, data, ttl); }
        catch { report('fill'); }
      }
      // Earlier reservation checks can still be in transit until finish replies.
      pending.delete(key + token);
    }
  }

  return {
    /**
     * Return a cached value or run the loader. Excess requests and loader failures reject the read.
     * @template T
     * @param {Key} parts Cache key shared by calls with the same result shape.
     * @param {number} ttlSeconds Lifetime in seconds, from 1 to 86400.
     * @param {(signal: AbortSignal) => T | PromiseLike<T>} load Forward the signal to cancellable work.
     * @returns {Promise<T>}
     */
    async getOrLoad(parts, ttlSeconds, load) {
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
        return await readRemote(remote, key, snapshot, ttlSeconds, load);
      } finally { stats.pending--; }
    },
    /**
     * Invalidate a key after a successful source update.
     * @param {Key} parts
     * @returns {Promise<boolean>} False if deletion was unconfirmed and stale results may last until expiry.
     */
    async invalidate(parts) {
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
    /** Return a snapshot of cache activity and in-flight work. */
    stats: () => ({ ...stats, activeLoads: loaders.size, circuitOpen: remote?.circuitOpen() ?? false }),
    /** Abort running loaders and permanently close this cache. */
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
