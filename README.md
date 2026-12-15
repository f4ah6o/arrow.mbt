# arrow.mbt

Pure MoonBit による Apache Arrow 実装（`f4ah6o/arrow`）。`native` / `js` / `wasm` / `wasm-gc` の 4 ターゲットに対応し、インメモリのカラムナーデータ表現と Arrow IPC V5（Stream / File / LZ4・ZSTD 圧縮）の読み書きを提供します。

- モジュール名: `f4ah6o/arrow`（v0.1.0 / MIT）
- 対応ターゲット: `native`, `js`, `wasm`, `wasm-gc`

## パッケージ構成

| パッケージ | 役割 | 主な型・関数 |
| --- | --- | --- |
| `f4ah6o/arrow` | コアメモリモデル・スキーマ・型付き配列アクセス | `Schema`, `Field`, `DataType`, `Buffer`, `BufferView`, `Bitmap`, `ArrayData`, `ArrayBuilder`, `RecordBatch`, `PrimitiveArray`, `StringArray`, `BinaryArray`, `DecimalArray`, `TemporalArray`, `NestedArray` |
| `f4ah6o/arrow/ipc` | Arrow IPC V5 の読み取り・書き出し・サイズ制限制御 | `read_stream`, `read_file`, `StreamReader`, `FileReader`, `write_stream`, `write_stream_with_dictionary_deltas`, `write_file`, `write_file_lz4`, `ReadLimits` |

公開 API の一覧は [src/pkg.generated.mbti](src/pkg.generated.mbti) および [src/ipc/pkg.generated.mbti](src/ipc/pkg.generated.mbti) を参照してください。

## インストール

```sh
moon add f4ah6o/arrow
```

`moon.pkg` に必要なパッケージを追加します。

```moonbit
import {
  "f4ah6o/arrow",
  "f4ah6o/arrow/ipc",
}
```

## クイックスタート

### RecordBatch の構築と IPC Stream の読み書き

```moonbit
let schema = @arrow.Schema::new([
  @arrow.Field::new("id", Integer(Int64)),
  @arrow.Field::new("name", Utf8),
])

let id_builder = @arrow.ArrayBuilder::new(Integer(Int64))
id_builder.append(Some(Signed(1L)))
id_builder.append(Some(Signed(2L)))
let ids = id_builder.finish()

let name_builder = @arrow.ArrayBuilder::new(Utf8)
name_builder.append(Some(Text("alice")))
name_builder.append(None)
let names = name_builder.finish()

let batch = @arrow.RecordBatch::new(schema, [ids, names])

// IPC Stream として書き出して読み戻す
let bytes = @ipc.write_stream(schema, [batch])
let decoded = @ipc.read_stream(bytes)

// 型付き配列として値を取得
let id_col = @arrow.PrimitiveArray::signed(decoded.batches[0].columns[0])
let name_col = @arrow.StringArray::new(decoded.batches[0].columns[1])
// id_col.get(0L) => Some(1L), name_col.get(1L) => None
```

### 逐次読み取り・ランダムアクセスと安全上限 (`ReadLimits`)

大きなストリームや信頼できない入力を読む場合は、`StreamReader` / `FileReader` と `ReadLimits` を使用します。上限超過や破損データはパニックせず型付きエラー `ArrowError`（`Invalid` / `Unsupported` / `LimitExceeded`）を返します。

```moonbit
// Stream の逐次読み取り
let limits = { ..@ipc.ReadLimits::default(), max_body_bytes: 16 * 1024 * 1024 }
let stream = @ipc.StreamReader::new(@arrow.Buffer::new(stream_bytes).view(), limits~)
while stream.next() is Some(batch) {
  // batch.num_rows / batch.columns を処理
}

// File のバッチ番号指定アクセス
let file = @ipc.FileReader::new(@arrow.Buffer::new(file_bytes).view(), limits~)
let count = file.num_batches()
let first = file.get_batch(0)
```

## 現状の対応状況

### IPC Reader（読み取り）

- **形式・圧縮**: IPC V5 の File / Stream に対応。非圧縮に加え、`LZ4_FRAME` および `ZSTD`（フレームウィンドウ上限 128 MiB）のバッファ圧縮を復号できます。空バッファ・非圧縮バッファはコピーせず元のバイト列を参照します。
- **辞書差分**: 対応済みスキーマ内のトップレベルおよびネスト列の `Utf8` / 符号付き `Int64` 辞書差分に対応します。`StreamReader` は各バッチ読み取り時点の辞書を保持し、`FileReader` はフッター順に適用した最終辞書を全バッチで共有します。
- **メモリ保護**: `ReadLimits.max_body_bytes` はメッセージ格納サイズ・展開後バッファ合計サイズ・辞書結合時の累積コピー量のすべてに適用されます。
- **公式コーパス互換性（4 ターゲット共通）**:
  - 公式正常系: **131 / 182 PASS**（`FAIL: 0`, `UNSUPPORTED: 51`）
  - クラッシュ回帰（異常入力）: **137 / 137 PASS**（`FAIL: 0`, `Invalid: 123`, `Unsupported: 14`）
  - 将来メタデータバージョンの型付き拒否: **1 / 1 PASS**
  - 詳細は [IPC_READER_CONFORMANCE.md](IPC_READER_CONFORMANCE.md) を参照してください。

### IPC Writer（書き出し）

非圧縮 IPC V5（`write_stream`, `write_file`）、LZ4 圧縮 Feather V2 互換 File（`write_file_lz4`）、および辞書差分 Stream（`write_stream_with_dictionary_deltas`）を提供しています。

| データ型・構成 | `write_stream` | `write_file` | `write_file_lz4` | `write_stream_with_dictionary_deltas` |
| --- | :---: | :---: | :---: | :---: |
| スカラー型（Null / Bool / 整数 / Float16–64 / Decimal32–256 / 日時・期間 / Binary / Utf8 / Large / FixedSizeBinary） | 対応 | 対応 | 対応 | 対応 |
| トップレベル `FixedSizeList`（要素: 整数・Float16/32/64、幅 0 含む） | 対応 | 対応 | 対応 | 未対応 |
| トップレベル `BinaryView` / `Utf8View` | 対応 | 対応 | 未対応 | 未対応 |
| トップレベル `List<scalar>` / `Struct<scalar \| List \| LargeList>` / `List<Struct<scalar>>` / `Map<Utf8, scalar>` | 対応 | 対応 | 対応 | 制約あり |
| トップレベル `LargeList<scalar>` | 対応 | 対応 | 対応 | 未対応 |
| トップレベル `Utf8` 辞書（8/16/32/64 bit 符号付き・符号なしインデックス） | 対応（置換） | 対応（全バッチ一致必須） | 未対応 | 対応（末尾追記を差分出力） |
| トップレベル符号付き `Int64` 辞書（8/16/32/64 bit インデックス） | 対応（置換） | 対応（全バッチ一致必須） | 未対応 | 未対応 |
| ネスト `Utf8` 辞書（`List<Dictionary<Int, Utf8>>`, `List<Struct<...>>` 直下） | 対応 | 対応（全バッチ一致必須） | 未対応 | 未対応 |

### 主な制約・注意点

- **未対応の書き出し構成**: ネストした `FixedSizeList` / `BinaryView` / `Utf8View` / `Int64` 辞書、辞書の値としての View、符号なし `UInt64` 値の辞書、`LargeList` のネスト・辞書子要素は `ArrowError::Unsupported` を返します。
- **LZ4 File のサイズ上限**: `write_file_lz4` はバッファごとに LZ4 圧縮結果と非圧縮バイト列の小さい方を選択します。圧縮後サイズ・非圧縮換算サイズ（圧縮作業領域を含む）はいずれも **64 MiB 上限**です。
- **メタデータ**: スキーマ・フィールド・フッターの `KeyValue` メタデータは `value` が必須です（`None` は `Unsupported`、空バイト列 `Some(b"")` は保持）。
- **DuckDB-Wasm 連携**: DuckDB-Wasm（`1.33.1-dev124.0` ブラウザ版）の `insertArrowFromIPCStream` へ渡す場合は、非圧縮の `write_stream(schema, batches)` を使用してください。互換表と再現手順は [conformance/duckdb-wasm/README.md](conformance/duckdb-wasm/README.md) にまとめています。

## テストと開発

コアと IPC の単体テストを全ターゲットで実行します。

```sh
moon test --target all
```

公式 Arrow IPC コーパス・PyArrow との詳細照合やリファレンス測定手順は以下を参照してください。

- [IPC_READER_CONFORMANCE.md](IPC_READER_CONFORMANCE.md) — 製品 IPC Reader の公式コーパス互換性
- [CONFORMANCE.md](CONFORMANCE.md) — MoonArrow 参照ベースラインの測定結果
- [ARCHITECTURE.md](ARCHITECTURE.md) — Core API・IPC Reader/Writer の設計ドキュメント
- [conformance/duckdb-wasm/README.md](conformance/duckdb-wasm/README.md) — DuckDB-Wasm との双方向互換性検証

### ミューテーションテスト（`turtles`）とファジング（`moon-fuzz`）

`turtles`（[`gpui-mbt/turtles.mbt`](https://github.com/gpui-mbt/turtles.mbt)）によるミューテーションテスト設定（`turtles.toml`）と、`moon-fuzz`（[`f4ah6o/moon-fuzz`](https://github.com/f4ah6o/moon-fuzz)）による Pure MoonBit ファジングスイート（`fuzz/`）を備えています。

```sh
# ミューテーションテスト（対象ファイル指定や --in-diff に対応）
moon install f4ah6o/turtles/cmd/turtles@0.5.1
turtles --dir . --file src/bitmap.mbt --target native --affected --jobs 4

# Pure MoonBit ファジング（親ディレクトリに moon-fuzz を配置し moon.work で結合）
printf 'members = ["arrow.mbt", "arrow.mbt/fuzz", "moon-fuzz"]\n' > ../moon.work
moon -C fuzz test --target native
moon -C fuzz run cmd/main --target native
```
