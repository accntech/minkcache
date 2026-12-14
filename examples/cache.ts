// Copy to src/lib/server/cache.ts. Keep this module server-only.
import { createCache } from 'cache-aside';
import { env } from 'node:process';

function required(name: string) {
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

let instance: ReturnType<typeof initialize> | undefined;
export function readCache() {
  return instance ??= initialize();
}

// @sveltejs/adapter-node emits this after draining requests.
// For other adapters, call closeReadCache from the equivalent shutdown hook.
export function closeReadCache() {
  instance?.close();
  instance = undefined;
}
process.once('sveltekit:shutdown', closeReadCache);
