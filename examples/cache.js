// Keep this module on the server. Reuse the cache for the lifetime of the process.
import { createCache } from 'minkcache';
import { env } from 'node:process';

/** @param {string} name */
function required(name) {
  const value = env[name];
  if (!value) throw Error(`Missing ${name}`);
  return value;
}

function initialize() {
  const driver = env.CACHE_DRIVER ?? 'memory';
  if (driver !== 'none' && driver !== 'memory' && driver !== 'valkey' && driver !== 'redis') {
    throw Error('Unknown CACHE_DRIVER');
  }
  return createCache({
    driver,
    app: required('CACHE_APP'),
    environment: required('CACHE_ENV'),
    sourceId: required('CACHE_SOURCE_ID'),
    redisUrl: env.CACHE_URL,
    maxEntries: 256,
    maxPending: 256,
    loadTimeoutMs: 15000,
    maxValueBytes: 65536,
    onError: operation => console.warn('Cache unavailable', operation)
  });
}

/** @type {ReturnType<typeof initialize> | undefined} */
let instance;
export function readCache() {
  return instance ??= initialize();
}

/** Call after the application finishes draining requests or jobs. */
export function closeReadCache() {
  instance?.close();
  instance = undefined;
}
