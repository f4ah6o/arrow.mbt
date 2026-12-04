// Run from any directory. Dependencies live in a disposable npm project.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { readFile, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { createRequire } from 'node:module';
import { dirname, join, resolve } from 'node:path';

const args = process.argv.slice(2);
const fixtures = new Map([['--list', 'list'], ['--struct', 'struct'], ['--nested', 'nested'],
  ['--map', 'map'], ['--struct-list', 'struct-list'], ['--nested-enum', 'nested-enum'],
  ['--vector', 'vector']]);
const fixtureName = fixtures.get(args[0]);
if (fixtureName) args.shift();
const [dependencies, output, ...extra] = args;
if (!dependencies || dependencies.startsWith('--') || extra.length) {
  throw new Error('usage: node capture.mjs [--list|--struct|--nested|--map|--struct-list|--nested-enum|--vector] <npm-project-directory> [new-output-file]');
}

const provenance = JSON.parse(await readFile(new URL('./provenance.json', import.meta.url), 'utf8'));
const { producer } = provenance;
const expected = fixtureName
  ? JSON.parse(await readFile(new URL(`./${fixtureName}-provenance.json`, import.meta.url), 'utf8'))
  : provenance;
const hash = (bytes) => createHash('sha256').update(bytes).digest('hex');
const sql = await readFile(new URL(`./${fixtureName ?? 'query'}.sql`, import.meta.url));
assert.equal(hash(sql), expected.sql_sha256, 'SQL SHA-256');

const sqlText = sql.toString('utf8');
const [setup, query] = fixtureName === 'nested-enum'
  ? sqlText.split('\n\n')
  : ['', sqlText];

const dependenciesRequire = createRequire(join(resolve(dependencies), 'package.json'));
const { build } = dependenciesRequire('esbuild');
const { chromium } = dependenciesRequire('playwright');
const dist = dirname(dependenciesRequire.resolve('@duckdb/duckdb-wasm/dist/duckdb-base.wasm'));
const manifest = JSON.parse(await readFile(join(dist, '..', 'package.json'), 'utf8'));
assert.equal(manifest.name, producer.name);
assert.equal(manifest.version, producer.version);
for (const [file, expectedHash] of Object.entries(producer.asset_sha256)) {
  assert.equal(hash(await readFile(join(dist, file))), expectedHash, `${file} SHA-256`);
}

// The browser entry imports Apache Arrow, but we bypass the query() method
// that turns the worker result into a JS Table. Bundling only resolves imports.
const bundle = await build({
  entryPoints: [join(dist, 'duckdb-browser.mjs')],
  platform: 'browser', format: 'esm', bundle: true, write: false,
});
const assets = new Map([
  ['/', ['text/html', '<!doctype html><title>DuckDB-Wasm IPC capture</title>']],
  ['/duckdb.mjs', ['text/javascript', bundle.outputFiles[0].contents]],
  ['/duckdb-browser-base.worker.js', ['text/javascript',
    await readFile(join(dist, 'duckdb-browser-base.worker.js'))]],
  ['/duckdb-base.wasm', ['application/wasm', await readFile(join(dist, 'duckdb-base.wasm'))]],
]);
const server = createServer((request, response) => {
  const asset = assets.get(request.url);
  if (!asset) {
    response.writeHead(404).end();
    return;
  }
  response.writeHead(200, { 'Content-Type': asset[0] }).end(asset[1]);
});
server.listen(0, '127.0.0.1');
await once(server, 'listening');
async function capture(origin, repeats) {
  const browser = await chromium.launch();
  try {
    assert.equal(browser.version(), provenance.chromium_version, 'Chromium version');
    const page = await browser.newPage();
    await page.goto(origin);
    const { version, captures } = await page.evaluate(async ({ setup, query, repeats }) => {
      const { AsyncDuckDB, VoidLogger } = await import('/duckdb.mjs');
      const worker = new Worker('/duckdb-browser-base.worker.js');
      const db = new AsyncDuckDB(new VoidLogger(), worker);
      try {
        await db.instantiate(location.origin + '/duckdb-base.wasm');
        const conn = await db.connect();
        try {
          if (setup) {
            for (const statement of setup.split('\n')) await conn.query(statement);
          }
          const captures = [];
          for (let i = 0; i < repeats; i++) {
            const raw = await conn.useUnsafe((bindings, id) => bindings.runQuery(id, query));
            captures.push(Array.from(raw));
          }
          return { version: await db.getVersion(), captures };
        } finally {
          await conn.close();
        }
      } finally {
        await db.terminate();
      }
    }, { setup, query, repeats });
    assert.equal(version, producer.duckdb_version);
    return captures.map((bytes) => Buffer.from(bytes));
  } finally {
    await browser.close();
  }
}

try {
  const origin = `http://127.0.0.1:${server.address().port}`;
  const [first, repeated] = ['nested', 'map', 'struct-list', 'nested-enum'].includes(fixtureName)
    ? [...await capture(origin, 1), ...await capture(origin, 1)]
    : await capture(origin, 2);
  const fixture = await readFile(new URL(`./${fixtureName ?? 'ordered-query'}.arrows`, import.meta.url));
  assert.equal(fixture.length, expected.payload_bytes);
  assert.equal(hash(fixture), expected.payload_sha256, 'repository fixture SHA-256');
  for (const payload of [first, repeated]) {
    assert.equal(payload.length, expected.payload_bytes);
    assert.equal(payload.subarray(0, 4).toString('hex'), 'ffffffff', 'IPC Stream marker');
    assert.equal(payload.subarray(-8).toString('hex'), 'ffffffff00000000', 'IPC Stream end marker');
    if (fixtureName === 'struct') {
      // This pinned Stream has one three-row batch. The parent mask is at
      // 656, the Int64 child mask at 664, and that child's values at 672.
      // Only the child's own null rows may carry unspecified backing bytes.
      assert.deepEqual(expected.zeroed_null_value_bytes, [680, 696]);
      const [start, end] = expected.zeroed_null_value_bytes;
      assert.equal(payload[656] & 7, 0b011, 'Struct parent validity');
      assert.equal(payload[664] & 7, 0b001, 'Int64 child validity');
      assert.ok(payload.subarray(0, start).equals(fixture.subarray(0, start)) &&
        payload.subarray(end).equals(fixture.subarray(end)), 'unexpected Struct layout or data');
      payload.fill(0, start, end);
    }
    assert.equal(hash(payload), expected.payload_sha256, 'captured fixture SHA-256');
    assert.ok(payload.equals(fixture), 'captured IPC differs from the repository fixture');
  }
  if (output) await writeFile(output, first, { flag: 'wx' });
  const representation = fixtureName === 'struct' ? 'canonicalized' : 'raw';
  console.log(`DuckDB-Wasm ${producer.duckdb_version}: reproduced ${first.length} ${representation} IPC Stream bytes`);
} finally {
  await new Promise((done, fail) => server.close((error) => error ? fail(error) : done()));
}
