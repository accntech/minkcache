import { test, expect, afterEach } from 'bun:test';
import { createCache } from './index';
import { createClient } from '@libsql/client';
import { drizzle } from 'drizzle-orm/libsql';
import { sql } from 'drizzle-orm';
import { randomUUID } from 'node:crypto';
const base = { app: 'test', sourceId: 'file:a', environment: 'test' };
const clients: ReturnType<typeof createCache>[] = [];
function make(opts: Partial<Parameters<typeof createCache>[0]> = {}) {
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
    expect(() => make({ sourceId: sourceId as string })).toThrow('sourceId');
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
  const config = {driver: 'valkey' as const, redisUrl, app: 'demo-' + randomUUID(), sourceId: 'public-api'};
  const a = make(config);
  const same = make({...config, driver: 'redis'});
  const b = make({...config, sourceId: 'private-api'});
  const stage = make({...config, environment: 'stage'});
  const other = make({...config, app: 'other-' + config.app});
  const key = ['items', 2] as const;
  const read = (c: typeof a, value: string) => c.getOrLoad(key, 15, () => value);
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
for (const driver of ['memory', 'valkey', 'redis'] as const) {
  const redisUrl = driver === 'redis' ? process.env.TEST_REDIS_URL : process.env.TEST_VALKEY_URL;
  const run = driver !== 'memory' && !redisUrl ? test.skip : test;
  const setup = () => ({ driver, redisUrl, app: 'test-' + randomUUID() });
  run(driver + ' caches falsy results, coalesces loads and retries loader errors', async () => {
    const c = make(setup());
    let count = 0;
    const read = () => c.getOrLoad(['r'], 15, async () => { count++; return null as boolean | null; });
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
    const start = Promise.withResolvers<void>();
    const release = Promise.withResolvers<number>();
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
      const read = (cache: typeof a, db: typeof first) => cache.getOrLoad(['items',1],15,
        async () => db.all<{name:string}>(sql`select name from items`));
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
