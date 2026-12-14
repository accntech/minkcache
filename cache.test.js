import { test, expect, afterEach } from 'bun:test';
import { createCache } from './index.js';
import { createClient } from '@libsql/client';
import { drizzle } from 'drizzle-orm/libsql';
import { sql } from 'drizzle-orm';
import { randomUUID } from 'node:crypto';
const base = { app: 'test', sourceId: 'file:a', environment: 'test' };
/** @typedef {ReturnType<typeof createCache>} Cache */
/** @type {Cache[]} */
const clients = [];
/** @param {Partial<import('./index.js').CacheOptions>} [opts] */
function make(opts = {}) {
  const cache = createCache({ ...base, ...opts });
  clients.push(cache);
  return cache;
}
afterEach(() => { for (const c of clients.splice(0)) c.close(); });
test('disabled mode always loads', async () => {
  const c = make({driver: 'none'});
  for (const value of [1,2]) expect(await c.getOrLoad(['x'], 10, async () => value)).toBe(value);
});
test('bounded LRU and skipped non-JSON results', async () => {
  const c = make({maxEntries: 1});
  for (const k of ['a','b','a']) await c.getOrLoad([k],5,async () => k);
  expect(c.stats().loads).toBe(3);
  for (const result of [12n, new Date(), {a: undefined}, NaN, 'x'.repeat(65537)]) {
    expect(await c.getOrLoad(['other'], 10, async () => result)).toBe(result);
  }
  expect(c.stats().skipped).toBe(5);
});
test('unavailable Valkey falls through and reports invalidation failure', async () => {
  const c = make({driver:'valkey',redisUrl:'redis://127.0.0.1:1'});
  expect(await c.getOrLoad(['x'],10,async () => 42)).toBe(42);
  expect(await c.invalidate(['x'])).toBe(false);
  expect(c.stats().errors).toBeGreaterThan(0);
});
test('requires non-empty source IDs, including in JavaScript calls', () => {
  for (const sourceId of ['', '  ', 4, null, undefined]) {
    expect(() => make({ sourceId: /** @type {string} */ (sourceId) })).toThrow('sourceId');
  }
});
test('caches a synchronous function', async () => {
  const c = make();
  const read = () => c.getOrLoad(['square', 12], 30, () => 12 * 12);
  expect(await read()).toBe(144);
  expect(await read()).toBe(144);
  expect(c.stats().hits).toBe(1);
});
const redisUrl = process.env.TEST_VALKEY_URL || process.env.TEST_REDIS_URL;
test.skipIf(!redisUrl)('remote drivers respect app, source, environment and invalidation boundaries', async () => {
  const config = {driver: /** @type {const} */ ('valkey'), redisUrl, app: 'demo-' + randomUUID(), sourceId: 'public-api'};
  const a = make(config);
  const same = make({...config, driver: 'redis'});
  const b = make({...config, sourceId: 'private-api'});
  const stage = make({...config, environment: 'stage'});
  const other = make({...config, app: 'other-' + config.app});
  /** @type {import('./index.js').Key} */
  const key = ['items', 2];
  /**
   * @param {Cache} c
   * @param {string} value
   */
  const read = (c, value) => c.getOrLoad(key, 15, () => value);
  expect(await read(a, 'A')).toBe('A');
  expect(await read(same, 'duplicate')).toBe('A');
  expect(await read(b, 'B')).toBe('B');
  expect(await read(stage, 'stage')).toBe('stage');
  expect(await read(other, 'other')).toBe('other');
  expect(await same.invalidate(key)).toBe(true);
  expect(await read(a, 'new')).toBe('new');
  expect(await read(b, 'oops')).toBe('B');
  expect(await read(stage, 'oops')).toBe('stage');
  expect(await read(other, 'oops')).toBe('other');
});
for (const driver of /** @type {const} */ (['memory', 'valkey', 'redis'])) {
  const redisUrl = driver === 'redis' ? process.env.TEST_REDIS_URL : process.env.TEST_VALKEY_URL;
  const run = driver !== 'memory' && !redisUrl ? test.skip : test;
  const setup = () => ({ driver, redisUrl, app: 'test-' + randomUUID() });
  run(driver + ' caches falsy results, coalesces loads and retries loader errors', async () => {
    const c = make(setup());
    let count = 0;
    const read = () => c.getOrLoad(['r'], 15, async () => { count++; return /** @type {boolean | null} */ (null); });
    await Promise.all([read(), read(), read()]);
    expect(await read()).toBeNull();
    expect(count).toBe(1);
    expect(c.stats().joined).toBe(2);
    await c.invalidate(['r']);
    await expect(c.getOrLoad(['r'], 15, async () => { throw Error('db failed'); })).rejects.toThrow('db failed');
    expect(await c.getOrLoad(['r'],15, async () => false)).toBe(false);
    expect(await read()).toBe(false);
    expect(c.stats().errors).toBe(0);
  });
  run(driver + ' caches parsed HTTP responses and retries on HTTP failure', async () => {
    const c = make({...setup(), sourceId: 'catalog-api'});
    let calls = 0;
    const server = Bun.serve({hostname:'127.0.0.1', port:0, fetch() {
      calls++;
      return calls === 1 ? new Response(null, { status:503 }) : Response.json({ items: [1, 2], calls });
    }});
    try {
      const read = () => c.getOrLoad(['items', 'en'], 30, async () => {
        const response = await fetch(server.url);
        if (!response.ok) throw Error('upstream ' + response.status);
        return await response.json();
      });
      await expect(read()).rejects.toThrow('upstream 503');
      expect(await read()).toEqual({items:[1,2], calls:2});
      expect(await read()).toEqual({items:[1,2], calls:2});
      expect(calls).toBe(2);
      expect(c.stats().hits).toBe(1);
    } finally { await server.stop(true); }
  });
  run(driver + ' expires reads', async () => {
    const c = make(setup());
    await c.getOrLoad(['ttl'],1,async () => 1);
    expect(await c.getOrLoad(['ttl'],1,async () => 2)).toBe(1);
    await Bun.sleep(1050);
    expect(await c.getOrLoad(['ttl'],1,async () => 2)).toBe(2);
  });
  run(driver + ' invalidation fences stale in-flight fills', async () => {
    const config = setup();
    const c = make(config);
    const writer = driver === 'memory' ? c : make(config);
    /** @type {PromiseWithResolvers<void>} */
    const start = Promise.withResolvers();
    /** @type {PromiseWithResolvers<number>} */
    const release = Promise.withResolvers();
    const p = c.getOrLoad(['r'], 10, async () => { start.resolve(); return release.promise; });
    await start.promise;
    expect(await writer.invalidate(['r'])).toBe(true);
    release.resolve(1);
    await p;
    expect(await c.getOrLoad(['r'],10,async () => 2)).toBe(2);
    expect(c.stats().errors).toBe(0);
  });
  run(driver + ' Drizzle reads stay separate across local databases, apps and tenants', async () => {
    const config = setup();
    const a = make(config);
    const b = make({...config, sourceId:'file:b'});
    const app2 = make({...config, app:config.app+'-2'});
    const same = driver === 'memory' ? a : make(config);
    const dbs = [0,1].map(() => createClient({url:'file::memory:'}));
    try {
      const [first,second] = dbs.map(d => drizzle(d));
      for (const [i, db] of [first,second].entries()) {
        await db.run(sql`create table items (name text)`);
        await db.run(sql`insert into items values (${'db'+i})`);
      }
      /**
       * @param {Cache} cache
       * @param {typeof first} db
       */
      const read = (cache, db) => cache.getOrLoad(['items',1],15,
        async () => db.all(sql`select name from items`));
      expect(await read(a,first)).toEqual([{name:'db0'}]);
      expect(await read(b,second)).toEqual([{name:'db1'}]);
      expect(await read(same,first)).toEqual([{name:'db0'}]);
      expect(same.stats().hits).toBe(1);
      expect(await app2.getOrLoad(['items',1],15,async () => 'different app')).toBe('different app');
      expect(await a.getOrLoad(['items',2],15,async () => 'different tenant')).toBe('different tenant');
      await first.run(sql`update items set name='new'`);
      await same.invalidate(['items',1]);
      expect(await read(a,first)).toEqual([{name:'new'}]);
      expect(await read(b,second)).toEqual([{name:'db1'}]);
      expect(b.stats().hits).toBe(1);
    } finally { for (const d of dbs) d.close(); }
  });
}

test('bounds distinct reads and waiters, including after invalidation', async () => {
  const c = make({maxPending: 2});
  /** @type {PromiseWithResolvers<number>} */
  const gate = Promise.withResolvers();
  const first = c.getOrLoad(['a'], 5, () => gate.promise);
  const joined = c.getOrLoad(['a'], 5, () => 2);
  try {
    expect(c.stats().pending).toBe(2);
    await expect(c.getOrLoad(['a'], 5, () => 3)).rejects.toThrow('capacity');
    expect(await c.invalidate(['a'])).toBe(true);
    await expect(c.getOrLoad(['b'], 5, () => 4)).rejects.toThrow('capacity');
  } finally {
    gate.resolve(1);
    expect(await Promise.all([first, joined])).toEqual([1, 1]);
  }
  expect(c.stats().pending).toBe(0);
  expect(await c.getOrLoad(['b'], 5, () => 4)).toBe(4);
});

test('deadline aborts a loader, fences late results and bounds uncancellable work', async () => {
  const c = make({maxPending: 1, loadTimeoutMs: 20});
  /** @type {PromiseWithResolvers<number>} */
  const gate = Promise.withResolvers();
  /** @type {AbortSignal | undefined} */
  let signal;
  const read = c.getOrLoad(['a'], 5, s => { signal = s; return gate.promise; });
  try {
    const outcome = await Promise.race([read.catch(e => e.message), Bun.sleep(300).then(() => 'still waiting')]);
    expect(outcome).toMatch(/timed out/);
    expect(signal?.aborted).toBe(true);
    expect(c.stats().pending).toBe(0);
    expect(c.stats().activeLoads).toBe(1);
    await expect(c.getOrLoad(['b'], 5, () => 1)).rejects.toThrow('capacity');
  } finally { gate.resolve(123); await read.catch(() => {}); }
  await Bun.sleep(0);
  expect(c.stats().activeLoads).toBe(0);
  expect(await c.getOrLoad(['a'], 5, () => 2)).toBe(2);
});

test('rejects unsafe limits', () => {
  for (const opts of [{maxPending:0}, {loadTimeoutMs:0}, {loadTimeoutMs:2**31}]) {
    expect(() => make(opts)).toThrow();
  }
});

test('bounded JSON encoding stops early and never invokes object accessors', async () => {
  const c = make({maxValueBytes: 8});
  let touched = false;
  const value = {large: 'x'.repeat(100), get later() { touched = true; return 1; }};
  await c.getOrLoad(['a'], 5, () => value);
  await c.getOrLoad(['b'], 5, () => ({get x() { touched = true; return 1; }}));
  expect(touched).toBe(false);
  expect(c.stats().skipped).toBe(2);
  await c.getOrLoad(['c'], 5, () => ['😀']);
  expect(await c.getOrLoad(['c'], 5, () => ['miss'])).toEqual(['😀']);
});

test('requires TLS off loopback and rejects URL option overrides', () => {
  for (const redisUrl of ['redis://cache.example', 'redis://127.0.0.1?host=other', 'rediss://cache.example?tls=false',
    'rediss://cache.example#fragment', 'https://cache.example', 'rediss://cache.example/not-a-db']) {
    expect(() => make({driver:'redis', redisUrl})).toThrow();
  }
  for (const redisUrl of ['rediss://user:p%40ss@cache.example:6380/1', 'redis://[::1]:6379', 'redis://localhost']) {
    expect(() => make({driver:'redis', redisUrl})).not.toThrow();
  }
});

test('async diagnostics failures are contained', async () => {
  let reported = false;
  const c = make({driver:'redis', redisUrl:'redis://127.0.0.1:1', onError:async () => {
    reported = true;
    throw Error('logging failed');
  }});
  expect(await c.getOrLoad(['a'], 5, () => 1)).toBe(1);
  await Bun.sleep(5);
  expect(reported).toBe(true);
});

test('close prevents deferred reads, new connections, and subsequent operations', async () => {
  let attempts = 0;
  const c = make({driver:'redis', redisUrl:'redis://127.0.0.1:1', onError:() => { attempts++; }});
  const before = c.getOrLoad(['a'], 5, () => 1);
  c.close();
  c.close();
  await expect(before).rejects.toThrow('closed');
  await expect(c.getOrLoad(['a'], 5, () => 1)).rejects.toThrow('closed');
  expect(await c.invalidate(['a'])).toBe(false);
  expect(attempts).toBe(0);
});

test('close aborts already running loaders', async () => {
  const c = make();
  /** @type {PromiseWithResolvers<void>} */
  const started = Promise.withResolvers();
  /** @type {PromiseWithResolvers<number>} */
  const gate = Promise.withResolvers();
  /** @type {AbortSignal | undefined} */
  let signal;
  const read = c.getOrLoad(['a'], 5, s => { signal = s; started.resolve(); return gate.promise; });
  await started.promise;
  c.close();
  gate.resolve(1);
  await expect(read).rejects.toThrow('closed');
  expect(signal?.aborted).toBe(true);
});

for (const driver of /** @type {const} */ (['redis','valkey'])) {
  const redisUrl = driver === 'redis' ? process.env.TEST_REDIS_URL : process.env.TEST_VALKEY_URL;
  const run = redisUrl ? test : test.skip;
  const setup = () => ({driver, redisUrl, app: 'test-' + randomUUID()});

  run(driver + ' enforces reader size limits and validates remote data', async () => {
    const opts = setup();
    const writer = make(opts);
    const small = make({...opts, maxValueBytes:8});
    const strict = make({...opts, validate: (_key, value) => typeof value === 'number'});
    for (const size of [10, 200]) {
      await writer.getOrLoad(['data', size], 5, () => 'a'.repeat(size));
      expect(await small.getOrLoad(['data', size], 5, () => 42)).toBe(42);
      expect(await strict.getOrLoad(['data', size], 5, () => 43)).toBe(43);
      expect(await writer.getOrLoad(['data', size], 5, () => 'miss')).toBe('a'.repeat(size));
    }
    expect(small.stats().hits).toBe(0);
    expect(strict.stats().hits).toBe(0);
  });

  run(driver + ' checks the current reservation before joining an older read', async () => {
    const opts = setup();
    const reader = make(opts), writer = make(opts);
    /** @type {PromiseWithResolvers<void>} */
    const started = Promise.withResolvers();
    /** @type {PromiseWithResolvers<string>} */
    const gate = Promise.withResolvers();
    const old = reader.getOrLoad(['x'], 5, () => { started.resolve(); return gate.promise; });
    await started.promise;
    expect(await writer.invalidate(['x'])).toBe(true);
    const current = reader.getOrLoad(['x'], 5, () => 'fresh');
    gate.resolve('old');
    expect(await old).toBe('old');
    expect(await current).toBe('fresh');
    expect(await writer.getOrLoad(['x'], 5, () => 'missing')).toBe('fresh');
  });
}

test('enforces the encoded size of keys before loading', async () => {
  const c = make();
  await expect(c.getOrLoad(['😀'.repeat(1024)], 5, () => 1)).rejects.toThrow('key');
});

test('enforces the number of key parts before invalidating', async () => {
  await expect(make().invalidate(['a', ...Array(64).fill(1)])).rejects.toThrow('key');
});

test('rejects cache hits that fail optional schema validation', async () => {
  const c = make({validate: (_key, value) => typeof value === 'number'});
  await c.getOrLoad(['a'], 5, () => 'wrong shape');
  expect(await c.getOrLoad(['a'], 5, () => 1)).toBe(1);
});

test.skipIf(!redisUrl || process.env.TEST_DISPOSABLE_CACHE !== '1')(
  'a command timeout opens the circuit and later reads recover', async () => {
    const { Redis } = await import('ioredis');
    if (!redisUrl) throw Error('Missing disposable Redis URL');
    const control = new Redis(redisUrl);
    const c = make({driver:'redis', redisUrl, app:'test-' + randomUUID()});
    try {
      await c.getOrLoad(['warm'], 10, () => 1);
      await control.call('CLIENT', 'PAUSE', 600, 'ALL');
      expect(await c.getOrLoad(['slow'], 10, () => 2)).toBe(2);
      expect(c.stats().circuitOpen).toBe(true);
      expect(await c.invalidate(['warm'])).toBe(false);
      await Bun.sleep(1100);
      expect(await c.getOrLoad(['warm'], 10, () => 3)).toBe(1);
    } finally { control.disconnect(); }
  }
);

test.skipIf(!redisUrl)('remote validation uses the key that was hashed', async () => {
  const c = make({driver:'redis', redisUrl, app:'test-' + randomUUID(), validate: key => key[0] === 'original'});
  /** @type {[string]} */
  const key = ['original'];
  await c.getOrLoad(key, 5, () => 1);
  const hit = c.getOrLoad(key, 5, () => 2);
  key[0] = 'changed';
  expect(await hit).toBe(1);
});

test('does not execute key accessors', async () => {
  /** @type {[string]} */
  const key = ['original'];
  let touched = false;
  Object.defineProperty(key, '0', {get() { touched = true; return 'changed'; }});
  await expect(make().getOrLoad(key, 5, () => 1)).rejects.toThrow('key');
  expect(touched).toBe(false);
});

test('keeps slow asynchronous error handlers bounded during an outage', async () => {
  /** @type {PromiseWithResolvers<void>} */
  const gate = Promise.withResolvers();
  let reads = 0;
  const c = make({driver:'redis', redisUrl:'redis://127.0.0.1:1', onError: async op => {
    if (op === 'read') reads++;
    await gate.promise;
  }});
  try {
    for (let i = 0; i < 4; i++) await c.getOrLoad(['a'], 5, () => i);
    expect(reads).toBe(1);
    expect(c.stats().errors).toBeGreaterThanOrEqual(4);
  } finally { gate.resolve(); }
});

test('does not publish results that block past the loader deadline', async () => {
  const c = make({loadTimeoutMs:10});
  await expect(c.getOrLoad(['sync'], 5, () => { Bun.sleepSync(25); return 1; })).rejects.toThrow('timed out');
  expect(await c.getOrLoad(['sync'], 5, () => 2)).toBe(2);
});

test.skipIf(!redisUrl)('a remote cache hit cannot escape shutdown during validation', async () => {
  const c = make({driver:'redis', redisUrl, app:'test-' + randomUUID(), validate: () => { c.close(); return true; }});
  await c.getOrLoad(['x'], 5, () => 1);
  await expect(c.getOrLoad(['x'], 5, () => 2)).rejects.toThrow('closed');
});
