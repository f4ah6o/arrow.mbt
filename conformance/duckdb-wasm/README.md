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

## dev124 の双方向互換性

以下は合成データで、DuckDB-Wasm `1.33.1-dev124.0` の Chromium ベースワーカーと
`insertArrowFromIPCStream` を使った結果。DuckDB エンジンは `v2.0.1`。
Arrow.mbt の Reader と PyArrow `26.0.1` は、保存した同じ Stream のスキーマ、バッチ、行順、値を照合する。
Arrow.mbt の native probe は全 8 ケースの各バッチで `validate_full()` を実行する。

下流の `f4ah6o/duckdb.mbt` #109 で DuckDB-Wasm が `1.33.1-dev124.0` に更新された。
同リポジトリの #102 では `@playwright/test` が `1.64.1` から `1.65.1` に更新された。
Chromium `159.0.8154.6` は Arrow 側の観測版と一致し、Arrow のハーネスは Playwright `1.65.2` に固定している。

| IPC Stream | Arrow.mbt native / PyArrow で読める | DuckDB-Wasm dev124 で直接取り込める |
|---|---|---|
| `runQuery` の通常スカラー、nullable List、`FixedSizeList<Float32,4>` | 3 ケースとも可 | 採取のみ |
| トップレベルの符号付き Int64 辞書の全量置換 | 可 | 可。512 行から得た集計結果 480 行が一致 |
| トップレベルの符号付き Int64 辞書の差分 | 可 | 取り込み時に `Dictionary concatenation is not yet supported` |
| 非圧縮の対照 | 可 | 可。256 行が一致 |
| LZ4_FRAME 圧縮 | 可 | 取り込み時に圧縮型 `1` の未対応エラー |
| ZSTD 圧縮 | 可 | 取り込み時に圧縮型 `2` の未対応エラー |

このブラウザー API に渡す Stream は、`write_stream(schema, batches)` で非圧縮にする。
トップレベルの符号付き Int64 辞書が変わると、この API は該当バッチの直前に辞書全体を出力する。

[dev124 のマニフェスト](dev124/manifest.json) に npm integrity、配布アセット 3 個、SQL、
入力と保存済み参照行のハッシュを記録した。ブラウザーとビルドツールの版も同じファイルに固定している。
採取した 608 バイトの通常スカラーは `dev124/ordinary.arrows` に生バイトのまま収録した。
dev115 との差はオフセット 592 と 595 にあり、どちらも 3 行目の NULL `observed_at` に属する。
dev124 の再採取では、妥当性バイト 568 が 3 行目の NULL を示すことを確認し、値領域 `[592,600)` 以外を全バイト照合する。
List の 624 バイトと FixedSizeList の 632 バイトには、dev115 と一致した既存ファイルを使う。

`full.arrows`、`delta.arrows` と `dictionary-rows.json` は、2026-12-04 の Int64 辞書検証で
PyArrow 26.0.1 から作成した合成入力と参照行をそのまま収録した。
各 Stream は 8 バッチ 512 行で、2 バッチ目以降の差分には 16 個ずつ値を追加している。
非圧縮対照と圧縮 2 種は、2026-12-05 の dev124 ホスト検証で PyArrow 26.0.1 が生成した同じ 256 行を使う。
ID は `9007199254740993 + i`。ラベルは `i` が 23 の倍数なら NULL、次に 19 の倍数なら空文字、それ以外は `日本語-` の 64 回繰り返し。
オフラインの照合は辞書のバッチ順と全値、圧縮コーデックと実際に圧縮された 4 バッファのフレーム識別子も検査する。

CI は収録済みの入力を使う。MoonBit の依存関係と PyArrow 26.0.1 が準備済みの checkout では、次のコマンドで照合できる。

```sh
python scripts/duckdb_wasm_dev124_reference.py
node --test conformance/duckdb-wasm/dev124/browser.test.mjs
```

Python コマンドに `--pyarrow-only` を付けると、MoonBit をビルドせずに保存済みデータを検査できる。

native probe は IPC を最大 32,768 バイトずつの 16 進文字列引数で受け取る。
最大の `full.arrows` はこの文字列だけで 543,840 バイト、`plain.arrows` は 302,688 バイトを使う。
ホストの `getconf ARG_MAX` で示される上限に、これらの文字列、実行ファイル名とモード・形式の引数、
継承環境、各文字列の終端 NUL、および OS が計上するオーバーヘッドを含めて収まる必要がある。
256 KiB の上限では不足する。検証に使った Linux ホストの上限は 2,097,152 バイトだった。
起動時に `E2BIG` が返った場合は、対象ケースとモードを表示して終了する。

### dev124 のブラウザー再採取と直接取り込み

Node.js と npm、および Chromium `159.0.8154.6` の実行ファイルを使う。
リポジトリ直下から次のコマンドを実行する。ロックファイルを使って依存を一時ディレクトリに配置する。
`chromium` には使用する実行ファイルの絶対パスを指定する。

```sh
deps=$(mktemp -d)
cp conformance/duckdb-wasm/dev124/package.json \
  conformance/duckdb-wasm/dev124/package-lock.json "$deps/"
npm ci --prefix "$deps" --ignore-scripts --no-audit --no-fund

chromium=/absolute/path/to/chromium
node conformance/duckdb-wasm/dev124/browser.mjs capture "$deps" "$chromium"
node conformance/duckdb-wasm/dev124/browser.mjs import "$deps" "$chromium"
```

`capture` の末尾に既存の出力ディレクトリを指定すると、照合した生バイトを新規ファイルに保存する。
`import` はケースごとに新しいブラウザーコンテキストとワーカーを起動し、SHA-256 照合済みの入力を直接渡す。
起動、バージョン確認、入力受信、SQL 実行の失敗やタイムアウトはテストを失敗させる。
