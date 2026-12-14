<img src="assets/icon.png" alt="MinkCache icon" width="96" height="96">

# MinkCache

Cache the result of a server-side function in memory, Redis or Valkey. On a miss, the package calls your function. It works with database queries, parsed HTTP responses and local computations. Your application keeps its own database connections, HTTP clients and authorization checks.

## Install

```sh
npm install minkcache
```

You can also use `pnpm add minkcache`, `yarn add minkcache` or `bun add minkcache`.

MinkCache is written in plain JavaScript with ES modules and TypeScript-compatible JSDoc. It ships TypeScript declarations for editor completion and type checking. Use it in a server, background worker or command-line script. The package requires Node.js 20 or later, or a runtime with compatible Node APIs and `ioredis` support. The test suite covers Node.js and Bun.

## Quick start

Save this example as `demo.mjs` and run it with `node demo.mjs` or `bun demo.mjs`. The default memory driver needs no external service.

```js
import { createCache } from 'minkcache';

const cache = createCache({
  app: 'store',
  environment: 'development',
  sourceId: 'catalog'
});

const key = ['product-v1', 42];
let price = 10;
const readPrice = () => cache.getOrLoad(key, 60, () => price);

try {
  console.log(await readPrice()); // 10, loaded from the source
  price = 12;
  console.log(await readPrice()); // 10, still cached
  await cache.invalidate(key);
  console.log(await readPrice()); // 12, loaded again
} finally {
  cache.close();
}
```

In a long-running application, create one cache per source and call `close()` after requests or jobs finish during shutdown. Keep the cache on the server.

## Cache an HTTP response

Replace the example URL with your endpoint. Pass the loader's abort signal to `fetch` and throw on failed requests so the next caller can retry.

```js
import { createCache } from 'minkcache';

const catalog = createCache({
  app: 'store',
  environment: 'production',
  sourceId: 'public-catalog-api'
});

/** @param {string} id */
export function product(id) {
  return catalog.getOrLoad(['product-v1', id], 60, async signal => {
    const res = await fetch(`https://example.com/products/${encodeURIComponent(id)}`, { signal });
    if (!res.ok) throw new Error(`Catalog returned ${res.status}`);
    return res.json();
  });
}

/** @param {string} id */
export async function productUpdated(id) {
  const deleted = await catalog.invalidate(['product-v1', id]);
  if (!deleted) console.warn('Cached product may stay stale until expiry');
}
```

## Configure a cache

Pass `app`, `environment` and `sourceId` to `createCache`. Choose a distinct app name for each application. App and environment names accept 1–64 ASCII letters, digits, underscores or hyphens. Use a stable, non-secret source ID for each database, API or data set. Change it when switching sources. Never use a password, token or credential-bearing URL.

The optional [server example](examples/cache.js) reads configuration from environment variables and exports `readCache()` and `closeReadCache()`. Copy it into your server code as `cache.js` and call `closeReadCache()` during shutdown.

```dotenv
CACHE_APP=ledger
CACHE_ENV=production
CACHE_SOURCE_ID=ledger-primary
CACHE_DRIVER=memory
```

| Driver | When to use it |
| --- | --- |
| memory | Default for a single long-lived process. Each process has its own entries. |
| redis or valkey | Workers sharing a cache and invalidations. Set CACHE_URL to the authenticated private endpoint. Both use ioredis. |
| none | Run the loader every time. Entries from previous runs remain until expiry. |

For Redis or Valkey, set `redisUrl` (`CACHE_URL` in the example) to a `rediss://` URL with a trusted server certificate. The client verifies the certificate and host. Plaintext `redis://` is restricted to IPv4 loopback, `[::1]`, or `localhost` (pinned to 127.0.0.1). This also applies to private networks. For a same-host deployment without TLS, bind the server to loopback. Percent-encode credentials, specify the database as a numeric path, and omit query parameters and fragments.

For a shared VPS, use a private interface or internal container network. Restrict each app's credentials to its own key pattern. A sample key pattern for the ledger app is `~read:v1:production:ledger:*`. Prefixes alone do not enforce access control. The remote driver uses EVAL, STRLEN, GET, SET and DEL plus connection and readiness commands. Confirm the required permissions in staging. Set a memory limit and eviction policy on a dedicated cache.

## Drizzle example

Adapt the schema imports to your project. Check access on every request before calling this function. This example assumes all authorized members of a company can see the same invoice count.

```js
// invoice-summary.js
import { eq, count } from 'drizzle-orm';
import { db } from './db.js';
import { invoices } from './db/schema.js';
import { readCache } from './cache.js';

/** @param {string} companyId
 * @returns {import('minkcache').Key}
 */
const key = companyId => ['invoice-count-v1', companyId];

/** @param {string} companyId */
export function invoiceCount(companyId) {
  return readCache().getOrLoad(key(companyId), 30, async () => {
    const [row] = await db.select({ total: count() })
      .from(invoices).where(eq(invoices.companyId, companyId));
    return row.total;
  });
}

/** @param {string} companyId */
export function invalidateCount(companyId) {
  return readCache().invalidate(key(companyId));
}
```

Call `await invalidateCount(companyId)` after the transaction commits. Every writer must invalidate all affected keys, including both companies after a transfer. No automatic ORM hooks run. If deletion fails, invalidate returns false. Use the source directly inside a transaction or when immediate freshness is required.

## Behavior and limits

`getOrLoad(key, ttlSeconds, loader)` returns a promise. Authorize every request independently. Include tenant, visibility scope, filters and pagination in the key. Avoid caching secrets, sessions or authorization decisions. Use one result shape and TTL per key and bump the key version when the shape changes.

Keys start with a nonempty string and accept strings, finite numbers except negative zero, booleans and null. The maximum is 64 parts and 4,096 bytes of encoded JSON. The shared key is `read:v1:<environment>:<app>:<source digest>:<key digest>`. TTL ranges from 1 to 86,400 seconds.

| Option | Default | Behavior |
| --- | ---: | --- |
| `maxEntries` | 256 | Least-recently-used memory entries. Expired items leave on access or eviction. |
| `maxValueBytes` | 65,536 | UTF-8 JSON byte limit on writes and reads. The remote script checks the size before returning data. |
| `maxPending` | 256 | Concurrent reads per instance, including callers sharing a load. Running loaders and remote invalidations each have their own limit of the same size. |
| `loadTimeoutMs` | 15,000 | Deadline per loader. Pass its AbortSignal to cancellable I/O. |

When a limit on concurrent reads or loaders is reached, new work rejects with a capacity error. An overloaded invalidation returns false. Handle overload at the request boundary. These limits and loader deadlines apply even with the `none` driver. Loader failures propagate. A timeout rejects the read and prevents a late cache fill. A loader that ignores cancellation keeps its slot until it settles. JavaScript cannot interrupt synchronous work, so a blocking loader may run past its deadline before the result is discarded.

Return plain JSON data. Dates, bigint, undefined, binary data, class instances, accessors, unsupported numbers, values deeper than 64 levels and oversized results bypass storage. Limit upstream response sizes and database result sets too. The cache budget applies to encoded data, and a large object or its field names can already occupy memory before encoding. Concurrent callers can share an object, so treat results as immutable.

Use the optional synchronous `validate(key, value)` callback to check decoded hits against the expected schema. For an invoice count, a validator could check `typeof value === 'number' && Number.isSafeInteger(value) && value >= 0`. Invalid or oversized remote values cause a source read and stay untouched until expiry or invalidation. Restrict write access to trusted applications.

## Concurrency and shutdown

Memory reads share an in-flight load by key. Each remote read checks the server reservation before sharing work with another caller on the same instance. After a successful invalidation, new reads cannot join an older reservation. Reads already in progress can still return their original result. Other workers may load independently. The 15-second reservation also prevents a late fill from overwriting a newer value.

Remote connections have a 500 ms connect timeout, a 750 ms readiness deadline, a 250 ms command timeout and a 500 ms socket timeout. A transport failure retires the connection and pauses new connection attempts for one second. Reads fall back to the source during this interval. Failed invalidations return false and stale entries may remain until expiry.

`cache.stats()` reports hits, loads, joined calls, skipped values, errors, pending requests, activeLoads and circuitOpen. `onError` receives the operation name. Concurrent errors for the same operation increment the counter while an earlier handler is running. Handler exceptions and rejections are contained. Call `cache.close()` on shutdown. It aborts loaders and permanently closes the instance. Create a new instance to resume caching.

## Migration from @local/turso-read-cache 0.1.0

1. Install `minkcache` and import `createCache` from it. Replace `createReadCache` with `createCache`.
2. Replace the `database` option with `sourceId`. The example now reads CACHE_SOURCE_ID independently of the database client's configuration. For a remote cache, replace the example's VALKEY_URL variable with CACHE_URL.
3. Keep getOrLoad and invalidate calls. The key format is unchanged. A different source identifier starts a cold cache. Coordinate all workers when switching namespaces so they invalidate the same entries.
4. Remove the old dependency once all imports have moved.

## Rebuild from source

The JavaScript source runs directly after installing dependencies. The build checks JSDoc types and emits ES modules and declarations under `dist/`. The check command also verifies the tests, example and consumer types.

```sh
bun install --frozen-lockfile
bun run build
bun run check
bun test
# Optional integration tests. Use only disposable local services.
TEST_VALKEY_URL=redis://127.0.0.1:49387 TEST_REDIS_URL=redis://127.0.0.1:49388 bun test
npm pack --dry-run
```

The local suite uses in-memory libSQL databases with Drizzle and a temporary loopback HTTP server. These database libraries are development dependencies only. Remote tests skip drivers whose test URLs are absent. Set `TEST_DISPOSABLE_CACHE=1` only for isolated test servers to enable the outage test. It temporarily pauses the selected server for all clients.

For a local install, run `npm pack` in the checkout, then run `npm install /path/to/minkcache-0.2.0.tgz` in your application.

## Publish to npm

Use Node.js, npm and Bun in the repository root. Set the release version in `package.json` and install the locked dependencies with `bun install --frozen-lockfile`.

```sh
npm publish --dry-run
```

Check the version, file list and test results. The publish hook runs the build, type checks and tests. Packing also builds the JavaScript and declarations. The archive contains the ES modules, TypeScript declarations, example, icon, README, license and package manifest.

When ready to release, sign in with `npm login`, confirm the account with `npm whoami`, then run `npm publish`. The package is configured for public access. Verify the release with `npm view minkcache version`.

## License

[MIT](LICENSE)
