// Compile-only checks against the declarations shipped to package consumers.
import { createCache } from 'minkcache';

/** @type {import('minkcache').CacheDriver} */
const driver = 'memory';
/** @type {import('minkcache').CacheOptions} */
const options = {
  app: 'test', environment: 'test', sourceId: 'types', driver,
  validate: (key, value) => key[0] === 'count' && typeof value === 'number',
  onError: operation => { console.warn(operation); }
};
/** @type {import('minkcache').Key} */
const key = ['count', 1, true, null];
const cache = createCache(options);
/** @type {Promise<number>} */
const syncResult = cache.getOrLoad(key, 30, () => 1);
/** @type {Promise<{name: string}>} */
const asyncResult = cache.getOrLoad(['user', 2], 30, async signal => {
  signal.throwIfAborted();
  return {name: 'example'};
});
/** @type {Promise<boolean>} */
const deleted = cache.invalidate(key);
/** @type {number} */
const pending = cache.stats().pending;

// @ts-expect-error Keys must start with a string.
cache.getOrLoad([1], 30, () => 1);
// @ts-expect-error The inferred result must retain the loader's return type.
cache.getOrLoad(key, 30, () => 1).then(count => count.toUpperCase());
// @ts-expect-error An asynchronous loader returns an object, not a number.
cache.getOrLoad(key, 30, async () => ({name: 'example'})).then(user => user.toFixed());
// @ts-expect-error Only supported cache drivers are accepted.
createCache({...options, driver: 'unknown'});
// @ts-expect-error The loader signal must be typed.
cache.getOrLoad(key, 30, signal => signal.nonexistent);
cache.close();
