import { expect, test } from 'bun:test';
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';

const root = new URL('./', import.meta.url);
const manifest = JSON.parse(readFileSync(new URL('package.json', root), 'utf8'));

test('npm publishes a public ESM package with matching entry points', () => {
  expect(manifest.name).toBe('minkcache');
  expect(manifest.license).toBe('MIT');
  expect(manifest.private).not.toBe(true);
  expect(manifest.publishConfig.access).toBe('public');
  const repository = 'https://github.com/accntech/minkcache';
  expect(manifest.repository.url).toBe(`git+${repository}.git`);
  expect(manifest.homepage).toBe(`${repository}#readme`);
  expect(manifest.bugs.url).toBe(`${repository}/issues`);
  expect(manifest.main).toBe(manifest.exports['.'].import);
  expect(manifest.types).toBe(manifest.exports['.'].types);
  expect(manifest.type).toBe('module');
});

test('npm pack builds a self-contained distribution and Node can import it', () => {
  const [pack] = JSON.parse(execFileSync('npm', ['pack', '--dry-run', '--silent', '--json'], {
    cwd: root, encoding: 'utf8'
  }));
  const files = pack.files.map((/** @type {{path: string}} */ file) => file.path).sort();
  expect(files).toEqual([
    'LICENSE', 'README.md', 'package.json', 'assets/icon.png', 'examples/cache.js',
    'dist/index.js', 'dist/index.d.ts', 'dist/json.js', 'dist/json.d.ts',
    'dist/remote.js', 'dist/remote.d.ts'
  ].sort());
  execFileSync('node', ['--input-type=module', '--eval', `
    import assert from 'node:assert/strict';
    import { createCache } from ${JSON.stringify(manifest.name)};
    const cache = createCache({ app: 'test', environment: 'test', sourceId: 'npm' });
    assert.equal(await cache.getOrLoad(['a'], 10, () => 1), 1);
    assert.equal(await cache.getOrLoad(['a'], 10, () => 2), 1);
    cache.close();
  `], { cwd: root });
}, 30000);

test('Node imports the JavaScript source directly without a build or a loader', () => {
  for (const name of ['index', 'json', 'remote', 'examples/cache']) {
    expect(existsSync(new URL(name + '.js', root))).toBe(true);
    expect(existsSync(new URL(name + '.ts', root))).toBe(false);
  }
  execFileSync('node', ['--input-type=module', '--eval', `
    import assert from 'node:assert/strict';
    import { createCache } from './index.js';
    const cache = createCache({ app: 'test', environment: 'test', sourceId: 'source' });
    assert.equal(await cache.getOrLoad(['x'], 5, () => 1), 1);
    assert.equal(await cache.getOrLoad(['x'], 5, () => 2), 1);
    cache.close();
  `], { cwd: root });
});

test('the reusable example leaves shutdown to the application', () => {
  execFileSync('node', ['--input-type=module', '--eval', `
    import assert from 'node:assert/strict';
    import 'minkcache';
    const events = process.eventNames();
    const { readCache, closeReadCache } = await import('./examples/cache.js');
    assert.deepEqual(process.eventNames(), events);
    const cache = readCache();
    assert.equal(readCache(), cache);
    closeReadCache();
    await assert.rejects(cache.getOrLoad(['x'], 10, () => 1), /closed/);
    assert.notEqual(readCache(), cache);
    closeReadCache();
  `], {
    cwd: root,
    env: { ...process.env, CACHE_DRIVER: 'memory', CACHE_APP: 'test', CACHE_ENV: 'test', CACHE_SOURCE_ID: 'example' }
  });
});
