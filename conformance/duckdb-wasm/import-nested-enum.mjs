// Run with the pinned npm project used by capture.mjs. No HTTP server is needed.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { dirname, join, resolve } from 'node:path';

const [dependencies, input, mode, ...extra] = process.argv.slice(2);
if (!dependencies || !input || (mode !== undefined && mode !== '--int64-replacement') || extra.length) {
  throw new Error('usage: node import-nested-enum.mjs <npm-project> <MoonBit-stream> [--int64-replacement]');
}
const int64Replacement = mode === '--int64-replacement';
const provenance = JSON.parse(await readFile(new URL('./provenance.json', import.meta.url)));
const { producer } = provenance;
const requireDependency = createRequire(join(resolve(dependencies), 'package.json'));
const { build, version: esbuildVersion } = requireDependency('esbuild');
assert.equal(esbuildVersion, '0.28.2');
assert.equal(requireDependency('playwright/package.json').version, '1.65.2');
const { chromium } = requireDependency('playwright');
const dist = dirname(requireDependency.resolve('@duckdb/duckdb-wasm/dist/duckdb-base.wasm'));
const manifest = JSON.parse(await readFile(join(dist, '..', 'package.json')));
assert.equal(manifest.name, producer.name);
assert.equal(manifest.version, producer.version);
const hash = bytes => createHash('sha256').update(bytes).digest('hex');
const assets = new Map();
for (const [file, expected] of Object.entries(producer.asset_sha256)) {
  const bytes = await readFile(join(dist, file));
  assert.equal(hash(bytes), expected, file);
  assets.set(file, bytes);
}
const payload = await readFile(input);
const fixtureLimit = (int64Replacement ? 256 : 64) * 1024;
assert.ok(payload.length > 8 && payload.length <= fixtureLimit, 'expected a small fixture Stream');
assert.equal(payload.subarray(0, 4).toString('hex'), 'ffffffff');
assert.equal(payload.subarray(-8).toString('hex'), 'ffffffff00000000');
const bundle = await build({
  entryPoints: [join(dist, 'duckdb-browser.mjs')],
  platform: 'browser', format: 'esm', bundle: true, write: false,
});

const sql = int64Replacement ? `
  SELECT slice_id AS part, category_id::VARCHAR AS id, count(*)::VARCHAR AS items,
    typeof(category_id) AS dtype
  FROM verification GROUP BY slice_id, category_id ORDER BY slice_id, category_id NULLS LAST
` : `SELECT id, region::VARCHAR AS region,
  cases[1].status::VARCHAR AS first_status, cases[2].status::VARCHAR AS second_status,
  cases[1].cost::VARCHAR AS first_cost, cases[2].cost::VARCHAR AS second_cost,
  array_length(cases)::VARCHAR AS n, cases IS NULL AS is_null,
  typeof(id) AS id_type, typeof(region) AS region_type, typeof(cases) AS cases_type,
  typeof(cases[1].status) AS status_type, typeof(cases[1].cost) AS cost_type
  FROM verification ORDER BY id`;
const a = [['-9223372036854775808', '1352'], ['42', '1351'], ['9007199254740993', '1351']];
const b = [['-9007199254740993', '1351'], ['42', '1351'], ['9007199254740993', '1352']];
const appended = [
  ['-9007199254740993', '1013'], ['42', '1013'], ['9007199254740993', '1014'],
  ['9223372036854775807', '1014'],
];
const expected = int64Replacement ? [a, b, b, appended, a].flatMap((groups, part) =>
  [...groups, [null, '42']].map(([id, items]) => [part, id, items, 'BIGINT']),
) : [
  [1, 'Japan', 'open', 'closed', '9007199254740993', '0', '2', false],
  [2, 'EU', null, null, null, null, '0', false],
  [3, 'US', null, null, null, null, null, true],
].map(row => [...row, 'INTEGER', 'VARCHAR', 'STRUCT(status VARCHAR, "cost" BIGINT)[]', 'VARCHAR', 'BIGINT']);

const routes = new Map([
  ['/', ['text/html', '<!doctype html><title>DuckDB-Wasm Stream verification</title>']],
  ['/duckdb.mjs', ['text/javascript', Buffer.from(bundle.outputFiles[0].contents)]],
  ['/worker.js', ['text/javascript', assets.get('duckdb-browser-base.worker.js')]],
  ['/duckdb-base.wasm', ['application/wasm', assets.get('duckdb-base.wasm')]],
  ['/moonbit.arrows', ['application/octet-stream', payload]],
]);
const origin = 'https://arrow026.invalid';
const browser = await chromium.launch({ timeout: 10000 });
try {
  assert.equal(browser.version(), provenance.chromium_version);
  const context = await browser.newContext();
  await context.route('**/*', route => {
    const url = new URL(route.request().url());
    const asset = url.origin === origin ? routes.get(url.pathname) : undefined;
    return asset ? route.fulfill({ contentType: asset[0], body: asset[1] }) : route.abort();
  });
  const page = await context.newPage();
  await page.goto(origin, { timeout: 10000 });
  const report = await page.evaluate(async sql => {
    const run = async () => {
      const { AsyncDuckDB, VoidLogger } = await import('/duckdb.mjs');
      const db = new AsyncDuckDB(new VoidLogger(), new Worker('/worker.js'));
      try {
        await db.instantiate(location.origin + '/duckdb-base.wasm');
        const conn = await db.connect();
        try {
          const data = new Uint8Array(await (await fetch('/moonbit.arrows')).arrayBuffer());
          const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', data));
          const sha256 = Array.from(digest, byte => byte.toString(16).padStart(2, '0')).join('');
          await conn.insertArrowFromIPCStream(data, { name: 'verification' });
          const table = await conn.query(sql);
          const rows = table.toArray().map(row => table.schema.fields.map(field => row[field.name]));
          return { version: await db.getVersion(), sha256, rows };
        } finally {
          await conn.close();
        }
      } finally {
        await db.terminate();
      }
    };
    let timeout;
    try {
      return await Promise.race([run(), new Promise((_, reject) => {
        timeout = setTimeout(() => reject(new Error('DuckDB-Wasm import timed out')), 20000);
      })]);
    } finally {
      clearTimeout(timeout);
    }
  }, sql);
  assert.equal(report.version, producer.duckdb_version);
  assert.equal(report.sha256, hash(payload));
  assert.deepEqual(report.rows, expected);
  console.log(JSON.stringify(report));
} finally {
  await browser.close();
}
