# DuckDB-Wasm の IPC 互換テスト

`ordered-query.arrows` は、`query.sql` を固定版 DuckDB-Wasm のブラウザ用
ベースワーカーで実行し、`connection.useUnsafe((bindings, id) => bindings.runQuery(id, sql))`
で取得した **Arrow IPC Stream** の生バイト列。 [上流の接続 API](https://github.com/duckdb/duckdb-wasm/blob/35828b15e8fb189945f41d94b4a460620a30c56f/packages/duckdb-wasm/src/parallel/async_connection.ts#L29-L46)
[downstream の DuckDB-Wasm 指定](https://github.com/f4ah6o/duckdb.mbt/blob/abf59832addedba41176e22bcf2c0f8e04116aa3/package.json)
と同じ npm 版を使用するが、duckdb.mbt の MoonBit API を実行するテストではない。

この経路では `runQuery` の結果は `ARROW1` ヘッダー／フッターを持つ IPC File
ではなく、継続マーカーで始まる Stream だった。
Apache Arrow JS の Table 化・再エンコードや PyArrow による書き直しはしない。
PyArrow と arrow.mbt の各ターゲットで同一の Stream を読み、SQL で定めた型、1 バッチ
3 行の順序、JS の安全整数範囲を超える BIGINT、日本語・空文字・NULL の違い、
マイクロ秒精度とエポック直前の日時を照合する。公式コーパスの件数は変更しない。

```sh
python scripts/duckdb_wasm_reference.py
```

## 生バイト列の再採取

Node.js 26 と npm を使い、リポジトリ直下で実行する。
固定版 Playwright が用意する Chromium は、簡易 HTTP サーバーのループバック
アドレスだけでローカルの SQL と Wasm を実行する。
DuckDB-Wasm 配布アセット、SQL、出力のハッシュは [provenance.json](provenance.json)
に記録する。再採取の結果は固定サンプルとバイト単位で一致しなければ失敗する。

```sh
deps=$(mktemp -d)
npm install --prefix "$deps" --ignore-scripts --no-audit --no-fund --save-exact \
  @duckdb/duckdb-wasm@1.33.1-dev115.0 apache-arrow@17.0.0 esbuild@0.28.2 playwright@1.65.2
"$deps/node_modules/.bin/playwright" install chromium
node conformance/duckdb-wasm/capture.mjs "$deps"
```

第 2 引数に新規ファイルのパスを指定すると、検証済みのバイト列も保存される。
CI の読み取りテストは、収録済みの 608 バイトを使い、DuckDB-Wasm や Chromium を
ダウンロードしない。
