import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';

import { compareCapture, compareImport, plainRows } from './browser.mjs';

const data = path => readFile(new URL(path, import.meta.url));
const ordinary = await data('ordinary.arrows');
const dev115 = await data('../ordered-query.arrows');
const manifest = JSON.parse(await data('manifest.json'));

test('dev115 and dev124 scalar captures differ only in the observed_at null slot', () => {
  const offsets = [...ordinary.keys()].filter(i => ordinary[i] !== dev115[i]);
  assert.deepEqual(offsets, [592, 595]);
  compareCapture('ordinary', dev115, ordinary);
  const newCapture = Buffer.from(ordinary);
  newCapture.fill(0xff, 592, 600);
  compareCapture('ordinary', newCapture, ordinary);
});

test('scalar comparison rejects changes to validity, valid timestamps, metadata and end marker', () => {
  for (const offset of [8, 568, 576, 591, 600, 607]) {
    const changed = Buffer.from(ordinary);
    changed[offset] ^= offset === 568 ? 0b100 : 1;
    assert.throws(() => compareCapture('ordinary', changed, ordinary), { name: 'AssertionError' });
    if (offset === 568) {
      assert.throws(() => compareCapture('ordinary', changed, changed), /recorded observed_at validity/);
    }
  }
  assert.throws(() => compareCapture('ordinary', ordinary.subarray(0, -1), ordinary),
    { name: 'AssertionError' });
});

for (const name of ['list', 'vector']) {
  test(`${name} comparison requires every byte`, async () => {
    const recorded = await data(manifest.captures[name].file);
    compareCapture(name, Buffer.from(recorded), recorded);
    const changed = Buffer.from(recorded);
    changed[592] ^= 1;
    assert.throws(() => compareCapture(name, changed, recorded), /raw Stream differs/);
  });
}

for (const name of ['delta', 'lz4', 'zstd']) {
  test(`${name} must fail during insertion with the pinned engine diagnostic`, () => {
    const spec = manifest.imports[name];
    const inputHash = spec.sha256;
    compareImport(name, { inputHash, insertError: spec.insert_error }, spec);
    for (const result of [
      { inputHash, rows: [] },
      { inputHash, sqlError: spec.insert_error },
      { inputHash, insertError: 'Worker timed out' },
      { inputHash, insertError: spec.insert_error + '\nother failure' },
      { inputHash: 'different', insertError: spec.insert_error },
    ]) {
      assert.throws(() => compareImport(name, result, spec), { name: 'AssertionError' });
    }
  });
}

test('full import compares the value and order of every aggregate row', async () => {
  const spec = manifest.imports.full;
  const inputHash = spec.sha256;
  const rows = JSON.parse(await data(manifest.dictionary_rows.file));
  compareImport('full', { inputHash, rows }, spec, rows);
  for (const changed of [rows.slice(1), [...rows].reverse(), [
    ...rows.slice(0, -1), { ...rows.at(-1), items: '-1' },
  ]]) {
    assert.throws(() => compareImport('full', { inputHash, rows: changed }, spec, rows),
      { name: 'AssertionError' });
  }
});


test('plain import compares all 256 rows including NULL, empty and BIGINT values', () => {
  const spec = manifest.imports.plain;
  const inputHash = spec.sha256;
  const rows = plainRows();
  compareImport('plain', { inputHash, rows }, spec, rows);
  assert.equal(rows[0].label, null);
  assert.equal(rows[19].label, '');
  assert.equal(rows.at(-1).id, '9007199254741248');
  const changed = rows.map(row => ({ ...row }));
  changed[19].label = null;
  assert.throws(() => compareImport('plain', { inputHash, rows: changed }, spec, rows),
    { name: 'AssertionError' });
});
