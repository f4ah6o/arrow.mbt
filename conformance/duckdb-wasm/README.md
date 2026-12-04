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

`list.arrows` は、同じ固定版のワーカーで [list.sql](list.sql) を実行して採取した
624 バイトの IPC Stream。SQL と出力のハッシュは [list-provenance.json](list-provenance.json)
に記録し、DuckDB-Wasm と Chromium の指定は既存の `provenance.json` を共有する。
`python scripts/ipc_list_writer_reference.py` で、生バイト列から File と Stream に書き戻し、
スキーマ、行順、BIGINT の精度、NULL 要素、空リスト、NULL リストを PyArrow で照合する。

`struct.arrows` は、同じワーカーで [struct.sql](struct.sql) を実行して採取した 744 バイトの IPC Stream を正規化したもの。
子フィールド `details.number` 自身の妥当性ビットが NULL を示す 2 行は、その値バッファの内容が未規定のため、採取時に該当する 16 バイトだけをゼロにする。
採取スクリプトは、親と子の妥当性ビットと対象範囲外の全バイトが固定サンプルに一致することを確認してから正規化する。
有効な子の値は、親が NULL の場合でも変更しない。再エンコードはせず、既存 2 サンプルは生バイト列のまま保持する。
SQL と正規化後のハッシュ、ゼロにした範囲は [struct-provenance.json](struct-provenance.json) に記録する。
`python scripts/ipc_struct_writer_reference.py` で File と Stream に書き戻し、
フィールド順、BIGINT の精度、日本語、空文字、子の NULL と親の NULL を PyArrow で照合する。

`nested.arrows` は、同じワーカーで [nested.sql](nested.sql) を実行して取得した 688 バイトの生の IPC Stream。
新規に起動した 2 つのブラウザセッションで同じバイト列を取得した。
SQL と出力のハッシュは [nested-provenance.json](nested-provenance.json) に記録する。
`python scripts/ipc_list_struct_writer_reference.py` で File と Stream に書き戻し、
List の要素フィールド、Struct のフィールド順、BIGINT、日本語、空文字、空リスト、NULL リストを照合する。

`map.arrows` は、[map.sql](map.sql) を同じワーカーで実行して取得した 712 バイトの生の IPC Stream。
SQL と出力のハッシュは [map-provenance.json](map-provenance.json) に記録する。
`python scripts/ipc_map_writer_reference.py` で、物理バッファを検査し、File と Stream に書き戻してキー順、BIGINT、空 Map と NULL Map を PyArrow で照合する。

`struct-list.arrows` は、[struct-list.sql](struct-list.sql) を同じワーカーで実行して取得した 696 バイトの生の IPC Stream。
独立したブラウザ採取の結果が一致し、葉に NULL スロットがなく、ボディのパディングがゼロであることを確認した。
SQL と出力のハッシュは [struct-list-provenance.json](struct-list-provenance.json) に記録する。
`python scripts/ipc_struct_list_writer_reference.py` で物理バッファを検査し、File と Stream に書き戻して PyArrow と照合する。
別の合成データでは、複数の List、独立した親・子・葉の妥当性ビット、各階層のスライスを検証する。

`nested-enum.arrows` は、[nested-enum.sql](nested-enum.sql) の `CREATE TYPE` とクエリを使って採取した 1,416 バイトの生の IPC Stream。
トップレベルの `region` と `cases` の Struct メンバー `status` がどちらも UInt8 の ENUM インデックスを使う。
[nested-enum-provenance.json](nested-enum-provenance.json) に SQL と出力のハッシュを記録した。
`python scripts/ipc_file_nested_dictionary_reference.py` で、両辞書とレコードの全バッファ、妥当性ビット、ゼロパディングを照合する。
変換した非圧縮 File は PyArrow のバッチ番号による読み取りと、辞書 ID・フッター索引の検査で確認する。

`vector.arrows` は、[vector.sql](vector.sql) を固定版のワーカーで実行して採取した 632 バイトの IPC Stream。
再エンコードは行わず、SQL と出力のハッシュを [vector-provenance.json](vector-provenance.json) に記録する。
`python scripts/ipc_fixed_size_list_writer_reference.py` で、非圧縮 File と Stream に書き戻し、`FLOAT[4]` に対応する FixedSizeList、空の子フィールド名、BIGINT の精度、Float32 の物理バイトを照合する。

## MoonBit の Stream をブラウザーに取り込む

固定済みの依存ディレクトリを使い、Arrow worktree の直下で実行する。
PyArrow 26.0.1 を使う検証スクリプトは全 4 ターゲットで新たに MoonBit プローブをビルドし、既存の `nested-enum.arrows` を入力する。
4 ターゲットで一致した Stream をファイルに保存する。

```sh
deps=/tmp/arrow009-duckdb.PSjZn7/.producer
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
timeout 180s "$deps/venv/bin/python" scripts/ipc_stream_nested_dictionary_reference.py \
  --browser-input "$work/moonbit.arrows"
timeout 60s node conformance/duckdb-wasm/import-nested-enum.mjs "$deps" "$work/moonbit.arrows"
```

ブラウザー検証では Playwright がリクエストをインメモリで処理するため、ループバックの HTTP サーバーは不要。
DuckDB-Wasm v2.0.0 の `insertArrowFromIPCStream` は保存した Stream のバイト列をそのまま受け取る。
入力の SHA-256、SQL の列型、ENUM の文字列、符号付き BIGINT の正確な文字列表現、空 List と NULL List を照合する。
Chromium の起動がサンドボックスで拒否される環境では、固定版 Chromium を起動できるホストで同じコマンドを実行する。

符号付き Int64 辞書置換の検証には、同じ依存ディレクトリを使う。
各ターゲットの通常の Stream を取り込み、パーティションと辞書値ごとの件数、各パーティションの NULL 42 件、BIGINT の型と正確な文字列表現を照合する。

```sh
"$deps/venv/bin/python" scripts/ipc_dictionary_writer_reference.py \
  --int64-writer-only --int64-writer-output "$work"
for target in native js wasm wasm-gc; do
  timeout 60s node conformance/duckdb-wasm/import-nested-enum.mjs \
    "$deps" "$work/$target-int64-replacement.arrows" --int64-replacement || exit 1
done
```

## IPC の再採取

Node.js 24.22.3 と npm を使い、リポジトリ直下で実行する。
固定版 Playwright が用意する Chromium は、簡易 HTTP サーバーのループバック
アドレスだけでローカルの SQL と Wasm を実行する。
DuckDB-Wasm 配布アセット、SQL、出力のハッシュは [provenance.json](provenance.json)
に記録する。再採取の結果は、Struct の場合は上記の正規化後に、固定サンプルとバイト単位で一致しなければ失敗する。

```sh
deps=$(mktemp -d)
npm install --prefix "$deps" --ignore-scripts --no-audit --no-fund --save-exact \
  @duckdb/duckdb-wasm@1.33.1-dev115.0 apache-arrow@17.0.0 esbuild@0.28.2 playwright@1.65.2
"$deps/node_modules/.bin/playwright" install chromium
node conformance/duckdb-wasm/capture.mjs "$deps"
node conformance/duckdb-wasm/capture.mjs --list "$deps"
node conformance/duckdb-wasm/capture.mjs --struct "$deps"
node conformance/duckdb-wasm/capture.mjs --nested "$deps"
node conformance/duckdb-wasm/capture.mjs --map "$deps"
node conformance/duckdb-wasm/capture.mjs --struct-list "$deps"
node conformance/duckdb-wasm/capture.mjs --nested-enum "$deps"
node conformance/duckdb-wasm/capture.mjs --vector "$deps"
```

依存ディレクトリの後に新規ファイルのパスを指定すると、照合済みのバイト列を保存する。
`--nested`、`--map`、`--struct-list`、`--nested-enum` は Chromium を起動し直して 2 回採取し、両方の生バイト列を照合する。
CI は収録済みの IPC Stream を使い、検証時に DuckDB-Wasm や Chromium を必要としない。
