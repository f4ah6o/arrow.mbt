// Opt-in browser replay. All requests are fulfilled by Playwright from local data.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const fixture = name => new URL(name, import.meta.url);
const json = async path => JSON.parse(await readFile(path, 'utf8'));
const sha256 = data => createHash('sha256').update(data).digest('hex');

async function pinnedBytes(spec) {
  const bytes = await readFile(fixture(spec.file));
  assert.equal(bytes.length, spec.bytes, spec.file);
  assert.equal(sha256(bytes), spec.sha256, spec.file);
  return bytes;
}

export function compareCapture(name, actual, recorded) {
  if (name !== 'ordinary') {
    assert.deepEqual(actual, recorded, `${name}: raw Stream differs`);
    return;
  }
  // The pinned stream's RecordBatch metadata puts the timestamp validity
  // buffer at 568 and value buffer at 576 (three signed 64-bit timestamps).
  // The offline reference also checks these offsets against that metadata.
  // Compare every byte of metadata, the validity bitmap and both valid values.
  assert.equal(recorded.length, 608);
  assert.equal(actual.length, recorded.length);
  assert.equal(recorded[568] & 0b111, 0b011, 'recorded observed_at validity');
  assert.equal(actual[568] & 0b111, 0b011, 'recaptured observed_at validity');
  assert.deepEqual(actual.subarray(0, 592), recorded.subarray(0, 592));
  assert.deepEqual(actual.subarray(600), recorded.subarray(600));
}

export function compareImport(name, result, spec, expectedRows) {
  assert.equal(result.inputHash, spec.sha256, `${name}: browser received different input bytes`);
  if (spec.insert_error) {
    assert.equal(result.insertError, spec.insert_error, `${name}: unexpected insertion result`);
  } else {
    assert.equal(result.insertError, undefined, `${name}: insertion failed`);
    assert.equal(result.rows.length, spec.matched_rows);
    assert.deepEqual(result.rows, expectedRows, `${name}: SQL rows differ`);
  }
}

export function plainRows() {
  return Array.from({ length: 256 }, (_, i) => ({
    id: (9007199254740993n + BigInt(i)).toString(),
    label: i % 23 === 0 ? null : i % 19 === 0 ? '' : '日本語-'.repeat(64),
    dtype: 'BIGINT',
  }));
}

const dictionarySQL = `
  SELECT slice_id AS part, category_id::VARCHAR AS id,
    count(*)::VARCHAR AS items, typeof(category_id) AS dtype FROM verification
  GROUP BY slice_id, category_id ORDER BY slice_id, category_id NULLS LAST
`;
const plainSQL = `
  SELECT id::VARCHAR AS id, label, typeof(id) AS dtype FROM verification ORDER BY id
`;

async function browserAssets(dependencies, pins) {
  const lock = await json(join(dependencies, 'package-lock.json'));
  const locked = lock.packages[`node_modules/${pins.name}`];
  assert.equal(locked.version, pins.version);
  assert.equal(locked.resolved, pins.resolved);
  assert.equal(locked.integrity, pins.integrity);
  const require = createRequire(join(dependencies, 'package.json'));
  const { chromium } = require('playwright');
  const { build, version } = require('esbuild');
  assert.equal(require('playwright/package.json').version, pins.playwright);
  assert.equal(version, pins.esbuild);
  const dist = dirname(require.resolve('@duckdb/duckdb-wasm/dist/duckdb-base.wasm'));
  const installed = await json(join(dist, '..', 'package.json'));
  assert.equal(installed.name, pins.name);
  assert.equal(installed.version, pins.version);
  const assets = new Map([
    ['/', ['text/html', '<!doctype html><title>DuckDB-Wasm IPC dev124</title>']],
  ]);
  for (const [name, type] of [
    ['duckdb-browser.mjs', 'text/javascript'],
    ['duckdb-browser-base.worker.js', 'text/javascript'],
    ['duckdb-base.wasm', 'application/wasm'],
  ]) {
    const data = await readFile(join(dist, name));
    assert.equal(sha256(data), pins.assets[name], name);
    assets.set('/' + name, [type, data]);
  }
  const bundle = await build({
    entryPoints: [join(dist, 'duckdb-browser.mjs')],
    platform: 'browser', format: 'esm', bundle: true, write: false,
  });
  assets.set('/duckdb.mjs', ['text/javascript', Buffer.from(bundle.outputFiles[0].contents)]);
  return { chromium, assets };
}

async function runCase(browser, assets, options) {
  const origin = 'https://arrow-dev124.invalid';
  const context = await browser.newContext({ serviceWorkers: 'block' });
  let timer;
  try {
    await context.route('**/*', route => {
      const url = new URL(route.request().url());
      const asset = url.origin === origin && assets.get(url.pathname);
      return asset ? route.fulfill({ contentType: asset[0], body: asset[1] }) : route.abort();
    });
    const page = await context.newPage();
    await page.goto(origin, { timeout: 10000 });
    return await Promise.race([
      page.evaluate(async ({ capture, sql, inputHash, duckdbVersion }) => {
        const { AsyncDuckDB, VoidLogger } = await import('/duckdb.mjs');
        const db = new AsyncDuckDB(new VoidLogger(), new Worker('/duckdb-browser-base.worker.js'));
        let conn;
        try {
          await db.instantiate(location.origin + '/duckdb-base.wasm');
          conn = await db.connect();
          const version = await db.getVersion();
          if (version !== duckdbVersion) throw new Error('unexpected DuckDB version: ' + version);
          if (capture) {
            const bytes = await conn.useUnsafe((bindings, id) => bindings.runQuery(id, sql));
            return Array.from(bytes);
          }
          const response = await fetch('/input.arrows');
          if (!response.ok) throw new Error('fixture request failed: ' + response.status);
          const bytes = new Uint8Array(await response.arrayBuffer());
          const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', bytes));
          const received = Array.from(digest, byte => byte.toString(16).padStart(2, '0')).join('');
          if (received !== inputHash) throw new Error('fixture SHA-256 differs in browser');
          try {
            await conn.insertArrowFromIPCStream(bytes, { name: 'verification' });
          } catch (error) {
            return { inputHash: received, insertError: String(error) };
          }
          const table = await conn.query(sql);
          const rows = table.toArray().map(row =>
            Object.fromEntries(table.schema.fields.map(field => [field.name, row[field.name]])));
          return { inputHash: received, rows };
        } finally {
          try {
            await conn?.close();
          } finally {
            await db.terminate();
          }
        }
      }, options),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error('DuckDB-Wasm case timed out after 25 seconds')), 25000);
      }),
    ]);
  } finally {
    clearTimeout(timer);
    await context.close();
  }
}

async function main([mode, dependencies, executablePath, output, ...extra]) {
  assert.ok(['capture', 'import'].includes(mode) && dependencies && executablePath
    && (mode === 'capture' || !output) && extra.length === 0,
    'usage: node browser.mjs <capture|import> <npm-project> <chromium-executable> [capture-output-directory]');
  const manifest = await json(fixture('manifest.json'));
  const { producer } = manifest;
  const { chromium, assets } = await browserAssets(resolve(dependencies), producer);
  const browser = await chromium.launch({ executablePath: resolve(executablePath), timeout: 12000 });
  const duckdbVersion = producer.duckdb_version;
  try {
    assert.equal(browser.version(), producer.chromium);
    if (mode === 'capture') {
      for (const [name, spec] of Object.entries(manifest.captures)) {
        const sql = await readFile(fixture(spec.sql));
        assert.equal(sha256(sql), spec.sql_sha256, spec.sql);
        const recorded = await pinnedBytes(spec);
        const result = await runCase(browser, assets, { capture: true, sql: sql.toString(), duckdbVersion });
        const actual = Buffer.from(result);
        compareCapture(name, actual, recorded);
        if (output) await writeFile(join(output, name + '.arrows'), actual, { flag: 'wx' });
        console.log(`${name}: ${actual.length} B, SHA-256 ${sha256(actual)}`);
      }
    } else {
      const expected = JSON.parse(await pinnedBytes(manifest.dictionary_rows));
      for (const [name, spec] of Object.entries(manifest.imports)) {
        const data = await pinnedBytes(spec);
        const caseAssets = new Map(assets).set('/input.arrows', ['application/octet-stream', data]);
        const sql = ['full', 'delta'].includes(name) ? dictionarySQL : plainSQL;
        const result = await runCase(browser, caseAssets, { sql, inputHash: spec.sha256, duckdbVersion });
        const expectedRows = name === 'full' ? expected : (name === 'plain' ? plainRows() : undefined);
        compareImport(name, result, spec, expectedRows);
        console.log(`${name}: ${spec.insert_error ? 'expected insertion rejection' : spec.matched_rows + ' SQL rows match'}`);
      }
    }
  } finally {
    await browser.close();
  }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  await main(process.argv.slice(2));
}
