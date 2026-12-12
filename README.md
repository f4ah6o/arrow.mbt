# arrow.mbt

Apache Arrow for MoonBit.
P0 では公式 Arrow IPC コーパスを使い、MoonArrow の読み取りと書き戻しを参照ベースラインとして測定する。
正常系の互換性、クラッシュ回帰、将来バージョンの拒否は集計表を分けて掲載する。
測定結果は [CONFORMANCE.md](CONFORMANCE.md)、P1 の設計に向けた評価は [ARCHITECTURE.md](ARCHITECTURE.md) を参照。

## Core をテストする

Core は共有バッファ、スキーマ、型付き列アクセス、ArrayBuilder、RecordBatch を提供する。
単体テストと QuickCheck を 4 ターゲットで実行する。 [Core API の設計](ARCHITECTURE.md#arrow-002-の-core-api) [型付きアクセス](ARCHITECTURE.md#arrow-003-の型付きアクセス)

```sh
moon test --target all
```

## IPC を読み取る

`f4ah6o/arrow/ipc` の `read_stream` と `read_file` は IPC のバイト列からスキーマとバッチを返す。
順次取得には `StreamReader`、バッチ番号での取得には `FileReader` を使える。 [製品 IPC の測定結果](IPC_READER_CONFORMANCE.md) [Reader の設計](ARCHITECTURE.md#arrow-004-の-ipc-reader)
File と Stream の非圧縮 IPC、および `LZ4_FRAME` と `ZSTD` のバッファ圧縮を読み取れる。
圧縮の復号時は圧縮されたバッファに復号先を確保し、空のバッファと非圧縮扱いのバッファは元のバイト列を参照する。
`ReadLimits.max_body_bytes` は、メッセージごとに格納サイズと圧縮バッファの復号後の合計サイズの両方を制限する。
Stream Reader は、対応済みのスキーマにあるトップレベルとネストした列の Utf8・符号付き Int64 辞書に差分を追記し、各バッチを読み取った時点の辞書を保持する。
File Reader は同じ種類の辞書の差分をフッターの辞書ベクター順に適用し、すべてのバッチで各 ID の最終辞書を使う。
差分を適用した辞書のサイズと、入力全体で辞書の結合に使った累積コピー量にも `max_body_bytes` を適用する。
ZSTD は各フレームのウィンドウを 128 MiB に制限する。 [LZ4 の設計](ARCHITECTURE.md#arrow-010-の-lz4-ipc-reader) [ZSTD の設計](ARCHITECTURE.md#arrow-011-の-zstd-ipc-reader)

## IPC Stream と File を書き出す

`f4ah6o/arrow/ipc` の `write_stream(schema, batches)` と `write_file(schema, batches)` は、非圧縮の IPC V5 を各形式のバイト列として返す。
Null、Boolean、整数、Float16/32/64、Decimal32/64/128/256、日時・期間、固定幅バイナリ、Binary、Utf8 と各 large 型に対応する。
非圧縮の File と Stream は、トップレベルの `FixedSizeList` に対応する。直下の要素には、8・16・32・64 ビットの符号付き・符号なし整数と Float16・Float32・Float64 を指定できる。幅0、空の子フィールド名、親と子の NULL を保持する。
ネストした FixedSizeList、上記以外の要素を持つ FixedSizeList、辞書差分 Writer での FixedSizeList は、バッチがなくても `Unsupported` になる。
非圧縮の File と Stream は、トップレベルの BinaryView と Utf8View に対応する。
12 バイト以下の値は 16 バイトの記述子に格納し、それより長い値は選択した行のデータだけを列ごとに 1 個のバッファに詰め直す。
ネストした View、辞書の値としての View、LZ4 Writer の View は未対応。 [View Writer の設計](ARCHITECTURE.md#arrow-030-の-view-writer)
トップレベルの Utf8 辞書列は、8・16・32・64 ビットの符号付き・符号なしインデックス、null、順序フラグを保持する。
`write_stream` はトップレベルの Utf8 辞書の値や並び順が変わると、そのバッチの直前に同じ辞書 ID で辞書全体を出力する。
`write_stream_with_dictionary_deltas(schema, batches)` を使うと、既存の辞書の末尾に値が追加された場合に差分だけを書き出せる。
差分の適用に必要な累積コピー量が既定の Reader の上限を超える場合や、辞書の途中の値や順序が変わった場合は、辞書全体を出力する。
`write_stream_with_dictionary_deltas` はスキーマにトップレベルの BinaryView または Utf8View があると、バッチがなくても `Unsupported` を返す。
File では、フィールドごとに全バッチで辞書の値と並び順が一致している必要がある。
非圧縮の `write_file` と `write_stream` は、トップレベルの符号付き Int64 辞書にも対応する。
8・16・32・64 ビットの符号付き・符号なしインデックス、順序フラグ、Int64 の全範囲を保持する。
File では各 ID の辞書の値・順序・妥当性が全バッチで一致する必要があり、辞書は一度だけ書き出す。
通常の Stream では直前の論理辞書が一致すれば再利用し、値の変更・並べ替え・末尾への追加があれば、該当バッチの直前に同じ ID で辞書全体を出力する。
インデックスの NULL と辞書エントリーの NULL は別々に保持し、NULL の下にある辞書値のバイトは安定性の比較から除く。
スキーマだけの場合は辞書ブロックを出力せず、ゼロ行バッチが参照する辞書は出力と比較の対象に含める。
ネストした Int64 辞書、符号なし UInt64 値の辞書、LZ4 Writer と辞書差分 Writer での Int64 辞書は未対応。
DuckDB-Wasm `1.33.1-dev124.0` のブラウザー版で `insertArrowFromIPCStream` に渡す場合は、`write_stream(schema, batches)` で非圧縮の IPC Stream を作る。
トップレベルの符号付き Int64 辞書が変わる場合は、この API が出力する全量置換を使う。 [合成入力での互換表と再現手順](conformance/duckdb-wasm/README.md#dev124-の双方向互換性)

非圧縮の `write_file` と `write_stream` は、トップレベルの標準 `List<Dictionary<整数, Utf8>>` と、トップレベルの標準 `List<Struct<…>>` の直接の Struct メンバーにある Utf8 辞書に対応する。
`write_stream` は、標準 `List` の直下にある辞書の論理値や順序が変わると、該当バッチの直前に同じ ID で辞書全体を出力する。
`write_file` のネストした辞書と、`write_stream` の `List<Struct<…>>` 内の辞書は、全バッチで論理値と順序が一致している必要がある。
空の List、NULL の親、ゼロ行バッチでも、その列に付属する辞書を比較する。
`write_stream_with_dictionary_deltas` と `write_file_lz4` はネストした辞書に対して `Unsupported` を返す。
メタデータの値は必須。未設定は `Unsupported`、明示的な空の値は保持する。
File はフッターの索引を備え、必要に応じてスキーマとは別のフッターメタデータを指定できる。
`write_file_lz4(schema, batches)` は、View 以外の対応済みスカラー列を Feather V2 互換の IPC File に書き出す。
同じスカラー型を使うトップレベルの標準 `List<scalar>`、`LargeList<scalar>`、`Struct<scalar…>`、`List<Struct<scalar…>>` 列にも対応する。
トップレベルの `FixedSizeList` 列は、直下の要素が 8・16・32・64 ビットの符号付き・符号なし整数、または Float16・Float32・Float64 の場合に対応する。幅ゼロも指定できる。
トップレベルの Struct の直下には、同じスカラー型のフィールドと、そのスカラー型を要素とする `List`・`LargeList` を混在させられる。
トップレベルの標準 `Map<Utf8, scalar>` にも対応する。Map のオフセットは選択した entries の範囲に合わせて符号付き 32 ビットのゼロ起点に振り直す。
List、LargeList、Struct、FixedSizeList、Map の妥当性ビットは葉の妥当性ビットと独立して保持し、親の NULL に隠れた物理データも選択範囲に含める。
バッファごとに LZ4 フレームと元のバイト列のうち小さい方を格納する。
圧縮後の File と、全レコードを非圧縮で格納した場合の File は、どちらも 64 MiB まで。
レコードのバッファを確保する前に、ヘッダーからトレーラーまでの非圧縮換算サイズを全バッチ分検査する。
各レコードは、パディング済みのバッファ、各配列のノード、長さゼロを含むバッファ記述子、フレームを計上する。
圧縮用の作業領域も、書き出し済みのバイト数と合わせて 64 MiB の上限で検査する。
[File Writer の設計](ARCHITECTURE.md#arrow-006-の-ipc-file-writer)

## 互換性を再測定する

MoonBit `1.0.0-rc1+3c0520448`、`moonrun`、Node.js `24.22.3`、Python 3.14、Git、Native ビルド用の C コンパイラを用意する。
Linux の GitHub Actions は同じ MoonBit と Node.js を使用する。 [MoonBit のインストール手順](https://www.moonbitlang.com/download)

```sh
python3 -m venv .conformance/venv
. .conformance/venv/bin/activate
python -m pip install -r conformance/requirements.txt
python -m unittest discover -s scripts
python scripts/typed_array_reference.py
python scripts/conformance.py --check
python scripts/ipc_reader_conformance.py --check
python scripts/duckdb_wasm_reference.py
python scripts/ipc_writer_reference.py
python scripts/ipc_lz4_list_struct_reference.py
python scripts/ipc_dictionary_writer_reference.py
python scripts/ipc_list_writer_reference.py
python scripts/ipc_struct_writer_reference.py
python scripts/ipc_struct_list_writer_reference.py
python scripts/ipc_map_writer_reference.py
python scripts/ipc_view_writer_reference.py
python scripts/ipc_fixed_size_list_writer_reference.py
python scripts/ipc_writer_roundtrip.py
```

型付き配列の検証は、PyArrow のバッファを Core で読み取り、Builder の出力を PyArrow で検証する。
LZ4 の Struct 検証では、PyArrow 26.0.1 が JSON から生成する 49,618 バイトの Feather を使う。
この Feather はトップレベルの Struct と List を含む 2 バッチで構成される。
DuckDB-Wasm のブラウザー採取データは、Int64 子配列の NULL 2 スロットの物理バイトを正規化した固定サンプルを再出力する。 [採取と正規化の手順](conformance/duckdb-wasm/README.md)
IPC の参照ベースライン測定は、初回に固定リビジョンの Arrow 公式コーパスと MoonArrow を取得する。
ランナーは入力の SHA-256 を照合し、4 ターゲットのケース別 JSON と Markdown を `.conformance/results/` に生成する。
`--target wasm` のようにターゲットを指定すると、対応するケース別 JSON だけを生成する。
`--check` は固定ベースラインとの一致を要求する。
意図したベースライン更新では `--check` を外して再測定し、生成 JSON の差分を確認したうえで `conformance/baseline/` と `CONFORMANCE.md` を更新する。

IPC Writer は、独立に構築した入力の検証とは別に、公式 IPC 10 入力の読み込み・書き戻しも CI で検証する。
4 ターゲットとも Reader 成功 10 件、Writer 書き戻し成功 6 件、旧データの値制約に対する規定どおりの拒否 4 件。
結果はローカルでは `.conformance/ipc-writer-roundtrip/`、CI ではターゲット別の `writer-roundtrip-*` に記録する。
[対象入力と判定の詳細](ARCHITECTURE.md#arrow-008-の公式-ipc-書き戻し)

File・Stream Writer は、既存のスカラー型を葉に持つトップレベルの標準 `List`、`Struct`、`List<Struct>` に対応する。
`write_file`、`write_stream`、`write_file_lz4` は、トップレベルの `LargeList<scalar>` にも対応する。
`write_file`、`write_stream`、`write_file_lz4` は、トップレベルの `Struct` の直下にも `LargeList<scalar>` を指定できる。
`LargeList` の直下には標準 `List` と同じスカラー型を指定できる。辞書、View、ネスト型の子は対象外。
`write_stream_with_dictionary_deltas` は `LargeList` を含むスキーマに対して `Unsupported` を返す。
トップレベルの標準 `Struct` は、既存のスカラーと標準 `List<スカラー>` をメンバーに持てる。
List と LargeList のオフセットは選択した子の範囲に合わせてゼロ起点に振り直す。
List と LargeList はそれぞれリトルエンディアンの符号付き 32 ビット・64 ビットオフセットを使い、ゼロ行バッチではゼロを一つ書き出す。
各階層の validity、NULL の親に隠れた物理値、フィールド順とメタデータを保持する。
子のない Struct も行数と NULL を保持する。
トップレベルの標準 Map は、32 ビットの Map オフセット、Utf8 キー、既存のスカラー値に対応する。
Map の `keys_sorted` と entries、key、value のフィールド定義を保持し、NULL の親が参照する範囲も含めて entries と key の物理的な NULL を拒否する。
PyArrow が生成した File・Stream と、DuckDB-Wasm が直接返した IPC Stream を使って検証する。
`python scripts/ipc_list_writer_reference.py` は、PyArrow 由来の LargeList の File・Stream 間の全 4 経路と、MoonBit が直接生成した File・Stream を各ターゲットで検証する。
`python scripts/ipc_struct_list_writer_reference.py` は、Struct 直下の List と LargeList について同じ 4 経路と直接出力を検証し、NULL に隠れた物理バッファも照合する。
`python scripts/ipc_lz4_list_struct_reference.py` は、スライスした `LargeList<Utf8>` の直接出力と PyArrow 由来の LZ4 File の書き戻しを検証し、非圧縮 File の全レコードバッファと照合する。
同スクリプトは、DuckDB-Wasm 由来の `Struct<List>` と、`LargeList` 単独または `List` と混在する Struct の LZ4 出力を、PyArrow の IPC・Feather リーダーと物理バッファで検証する。
同スクリプトは、DuckDB-Wasm の Map Stream、MoonBit が直接生成したスライス、PyArrow の LZ4 File からの Map 出力も検証する。PyArrow の IPC・Feather リーダーで読み、LZ4 フレームと非圧縮のまま格納したバッファを通常の File と照合する。

辞書列の Writer は、PyArrow の `dictionary_encode` 入力、Stream の辞書置換、公式の符号なし索引付き File・Stream で検証する。
Parquet 由来の `List<Dictionary<Int32, Utf8>>` の再生成と SHA-256 照合、安定した辞書の File・Stream 全4経路、辞書順が変わった場合の Stream 置換と File 拒否は、`python scripts/ipc_dictionary_writer_reference.py --list-dictionary-only` で確認できる。
Int64 辞書では、PyArrow 26.0.1 で再生成して SHA-256 を照合した 16,384 行・4 バッチの File と Stream を使う。
4 ターゲットそれぞれで File と Stream の全4経路を検証し、辞書フレームが ID ごとに一つであること、型と値が一致すること、出力が PyArrow の非辞書出力の 55% 以下であることを確認する。
Int64 辞書置換は、PyArrow 26.0.1 で再生成して SHA-256 を照合した 5 バッチ・各 4,096 行の Stream を使い、辞書の初回定義と置換が計 4 フレームになること、およびバッチごとの辞書と物理インデックスが一致することを確認する。
コーパスを使わずに Int64 Writer と Utf8 の回帰を確認するには `python scripts/ipc_dictionary_writer_reference.py --int64-writer-only` を実行する。 [DuckDB-Wasm での取り込み検証](conformance/duckdb-wasm/README.md)
同じ検証で、PyArrow が出力したトップレベルの Utf8 辞書の差分を両 Reader が読み取ることを確認する。
標準の `List<Dictionary<Int16, Utf8>>` を含む 5 バッチの Stream では、辞書全体の置換と差分追記の両方を生成し、Stream Reader の型、インデックス、バッチごとの辞書を確認する。
同じ入力を IPC File として生成し、File Reader の一括読み取りとバッチ番号による反復・逆順読み取りで、各バッチが同じ最終辞書を参照することを確認する。
この検証は上の 10 入力とは別に行う。

DuckDB-Wasm のブラウザ版がクエリから返した生の IPC Stream も、4 ターゲットと PyArrow で独立に読み取る。
この 1 ケースは公式コーパスの件数に含めない。 [再採取と検証の手順](conformance/duckdb-wasm/README.md)
