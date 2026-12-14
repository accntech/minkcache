# cache-aside

Cache the result of a server-side function in memory, Redis or Valkey. On a miss, the package calls your function. It works with database queries, parsed HTTP responses and local computations. Your application keeps its own database connections, HTTP clients and authorization checks.

## Install

Put the private tarball in your app's vendor directory. Keep it with your deployment files.

```sh
bun add ./vendor/cache-aside-0.2.0.tgz
```

## Start with a single source

```ts
import { createCache } from 'cache-aside';

const catalog = createCache({
  app: 'store',
  environment: 'production',
  sourceId: 'public-catalog-api',
  driver: 'memory'
});

export function product(id: string) {
  return catalog.getOrLoad(['product-v1', id], 60, async () => {
    const res = await fetch(`https://example.com/products/${encodeURIComponent(id)}`);
    if (!res.ok) throw new Error(`Catalog returned ${res.status}`);
    return res.json();
  });
}

export async function productUpdated(id: string) {
  const deleted = await catalog.invalidate(['product-v1', id]);
  if (!deleted) console.warn('Cached product may stay stale until expiry');
}
```

Replace the example URL with your endpoint. Return parsed JSON from the loader. Throw on a failed request so the next caller can retry. Cache only values that may be reused for the entire TTL. When several sources serve the same app, create a long-lived cache per source with a different sourceId.

## SvelteKit and Bun

Copy the included server example once into your app. It reads runtime variables via process.env, creates the cache lazily, and closes its connection when adapter-node emits its shutdown event.

```sh
mkdir -p src/lib/server
cp node_modules/cache-aside/examples/cache.ts src/lib/server/cache.ts
```

```dotenv
CACHE_APP=ledger
CACHE_ENV=production
CACHE_SOURCE_ID=ledger-primary
CACHE_DRIVER=memory
```

Choose a distinct CACHE_APP for each app. App and environment names accept 1–64 ASCII letters, digits, underscores or hyphens. CACHE_SOURCE_ID is a stable, non-secret label for the actual database, API or data set. Change it when switching the underlying source. Never use a password, token or credential-bearing URL. Put cache calls in server-only code.

| Driver | When to use it |
| --- | --- |
| memory | Default for a single long-lived process. Each process has its own entries. |
| redis or valkey | Workers sharing a cache and invalidations. Set CACHE_URL to the authenticated private endpoint. Both use ioredis. |
| none | Run the loader every time. Entries from previous runs remain until expiry. |

For a shared VPS, use a private interface or internal container network. Restrict each app's credentials to its own key pattern. A sample key pattern for the ledger app is `~read:v1:production:ledger:*`. Prefixes alone do not enforce access control. The remote driver uses EVAL, GET, SET and DEL plus connection and readiness commands. Confirm the required permissions in staging. Set a memory limit and eviction policy on a dedicated cache.

### Drizzle example

Adapt the schema imports to your project. Check access on every request before calling this function. This example assumes all authorized members of a company can see the same invoice count.

```ts
// src/lib/server/invoice-summary.ts
import { eq, count } from 'drizzle-orm';
import { db } from './db';
import { invoices } from './db/schema';
import { readCache } from './cache';

const key = (companyId: string) => ['invoice-count-v1', companyId] as const;

export function invoiceCount(companyId: string) {
  return readCache().getOrLoad(key(companyId), 30, async () => {
    const [row] = await db.select({ total: count() })
      .from(invoices).where(eq(invoices.companyId, companyId));
    return row.total;
  });
}

export function invalidateCount(companyId: string) {
  return readCache().invalidate(key(companyId));
}
```

Call `await invalidateCount(companyId)` after the transaction commits. Every writer must invalidate all affected keys, including both companies after a transfer. No automatic ORM hooks run. If deletion fails, invalidate returns false. Use the source directly inside a transaction or when immediate freshness is required.

## Behavior and limits

- `getOrLoad(key, ttlSeconds, loader)` returns a promise. The loader can be synchronous or asynchronous. Key tuples start with a nonempty string and may include strings, finite numbers, booleans and null. Include the tenant, visibility scope, filters and pagination wherever they affect results. Use one result shape and TTL per key. Bump the key version if the shape changes.
- The shared key is `read:v1:<environment>:<app>:<source digest>:<key digest>`. Authorize each request independently. Avoid caching secrets, sessions or authorization decisions.
- TTL ranges from 1 to 86,400 seconds. By default memory holds 256 least-recently-used entries and all drivers limit each cached JSON value to 65,536 bytes. Set maxEntries and maxValueBytes to tune these bounds. Expired memory entries are removed on use or eviction.
- Return plain JSON data. Dates, bigint, undefined, binary data, class instances and oversized results bypass storage. Convert them explicitly in the loader if needed. Concurrent callers can receive the same object, so treat returned values as immutable.
- Simultaneous calls for the same key share a load within one instance. A 15-second remote reservation protects against an old loader repopulating a deleted key. Other workers may still load concurrently. A load slower than the reservation can return without filling the cache.
- Connection and command timeouts are 500 ms and 250 ms respectively. Cache failures fall back to the loader. Loader exceptions propagate. External writes, lost invalidations, or switching drivers can leave stale entries until expiry. Monitor source load during outages and cold starts.
- Use `cache.stats()` for hits, loads, joined calls, skipped fills and errors. Configure onError to monitor failures. Compare actual source usage before and after deployment. Call `cache.close()` on shutdown.

## Migration from @local/turso-read-cache 0.1.0

1. Install the new tarball and change the import to `createCache` from `cache-aside`. Replace `createReadCache` with `createCache`.
2. Replace the `database` option with `sourceId`. The example now reads CACHE_SOURCE_ID independently of the database client's configuration. For a remote cache, replace the example's VALKEY_URL variable with CACHE_URL.
3. Keep getOrLoad and invalidate calls. The key format is unchanged. A different source identifier starts a cold cache. Coordinate all workers when switching namespaces so they invalidate the same entries.
4. Remove the old dependency once all imports have moved.

## Rebuild from source

```sh
bun install --frozen-lockfile
bun run build
bun run check
bun test
# Optional integration tests. Use only disposable local services.
TEST_VALKEY_URL=redis://127.0.0.1:49387 TEST_REDIS_URL=redis://127.0.0.1:49388 bun test
bun pm pack --filename cache-aside-0.2.0.tgz
```

The local suite uses in-memory libSQL databases with Drizzle and a temporary loopback HTTP server. These database libraries are development dependencies only. Remote tests skip drivers whose test URLs are absent.
