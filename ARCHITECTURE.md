# P1 に向けた IPC と列バッファの設計評価

## P0 の測定範囲

MoonArrow の固定リビジョンを `native`、`js`、`wasm`、`wasm-gc` で測定した。
各ターゲットの正常系 182 件は PASS 67 件、FAIL 1 件、UNSUPPORTED 114 件だった。
書き戻しは File 33 件と Stream 34 件が PyArrow の厳密検証を通過し、型と値が元の入力と一致した。
クラッシュ回帰 137 件は Invalid 100 件、Unsupported 36 件、LimitExceeded 1 件だった。
将来のメタデータバージョンを拒否するケースは、4 ターゲットとも期待した拒否を返した。 [ケース別の結果](conformance/baseline/) [集計](CONFORMANCE.md)

残る FAIL は、旧 Stream のゼロ行バッチを短いオフセットバッファとして拒否したケースである。
Map の 2 件は、IPC に記録した子フィールド名を直接読み取ることで比較できた。
PyArrow は Map の子フィールド名を正規化し、Arrow の Map 定義はその名前を強制しない。
比較器は Map を含むすべてのフィールドで IPC に記録された名前を照合する。 [Arrow の Schema.fbs](https://github.com/apache/arrow/blob/apache-arrow-26.0.1/format/Schema.fbs#L121-L155) [PyArrow が利用する C++ IPC 実装](https://github.com/apache/arrow/blob/apache-arrow-26.0.1/cpp/src/arrow/ipc/metadata_internal.cc#L381-L408)

## 互換性テストの計画

P1 以降の CI は MoonArrow の参照ベースラインと `f4ah6o/arrow` の製品実装を別々に実行し、製品実装の互換性を独立して検証する。
検証経路は以下の 3 つとする。

| 経路 | 比較内容 |
| --- | --- |
| 公式 IPC → MoonBit Reader → 値比較 | PyArrow を参照し、スキーマ、バッチ境界、値を照合する。 |
| 独立した論理データ → MoonBit Writer → PyArrow 比較 | Reader を経由せずに期待する列とバッチを構築し、Writer 出力を厳密検証する。Writer 互換性はこの経路で独立して判定する。 |
| 公式 IPC → MoonBit Reader → MoonBit Writer → PyArrow 比較 | File と Stream の書き戻しを検証する。Reader の結果に依存するため、独立した Writer 検証と併用する。 |

旧フィクスチャの値検証例外は Reader の参照入力にだけ適用する。
マニフェストが対象列と検証項目を指定し、Writer の出力は PyArrow で厳密に検証する。

## フレーミング

MoonArrow の `read_frame` は旧式の長さプレフィックス、継続マーカー、終端マーカー、メタデータ長、body 長を扱う。
File の読み取りはフッターのブロック情報を各メッセージの長さと照合する。
これらの読み取り手順と型付きエラーは再利用候補になる。
P1 では、両形式が共有するバイト範囲の処理と、File のフッターおよび Stream の順次処理を独立して扱う。
arrow-rs の File reader と Stream reader は、それぞれシークと順次読み取りに適した入口を持つ。
Arrow JS の MessageReader は長さプレフィックスを先に消費してメタデータをデコードする。 [Arrow IPC 仕様](https://arrow.apache.org/docs/format/Columnar.html#serialization-and-interprocess-communication-ipc) [MoonArrow](https://github.com/buildliming/MoonArrow/blob/8def3b84b78558d9a29ea46f318819f95252fac4/ipc.mbt) [arrow-rs](https://github.com/apache/arrow-rs/blob/2d598d23ac2dc0177d7ff014394933403967e13e/arrow-ipc/src/reader.rs) [Arrow JS](https://github.com/apache/arrow-js/blob/7a34e6812fba49fb732b78cc7aefbb0d2d38b274/src/ipc/message.ts)

## メタデータの解析

MoonArrow の FlatBuffers の参照追跡とサイズ付きベクトルの読み取りは再利用候補になる。
型タグとバージョンの分岐には対応範囲が埋め込まれている。
現行の分岐は Decimal、圧縮 body、ビッグエンディアンのスキーマ、および一部の辞書型などを型付きで拒否する。
P1 では、FlatBuffers の範囲を検証する処理と、Arrow の型や機能を受理する処理を分離する。
フィールド名、型パラメータ、子フィールド、null 許容、メタデータをそれぞれ保持すると、未対応の機能を判定する段階でも情報を失わずに済む。 [MoonArrow のメタデータ処理](https://github.com/buildliming/MoonArrow/blob/8def3b84b78558d9a29ea46f318819f95252fac4/metadata.mbt) [Arrow の Schema.fbs](https://github.com/apache/arrow/blob/apache-arrow-26.0.1/format/Schema.fbs)

## 境界検証

MoonArrow の `check_range` は長さの検証に減算を使い、`bounded_i64` は範囲を確かめてから 64 ビットの値を添字に変換する。
この検証手順と、型ごとに FieldNode と Buffer を数えて消費する設計は再利用候補になる。
P1 では、フレームと body の境界、バッファ範囲、型別のオフセットと子列の整合性を、バッファの参照を作る前に確認する。
データ不正、未対応、資源上限を型で区別すると、コーパスのクラッシュ回帰でも拒否の理由を追跡できる。
arrow-rs の `read_buffer` も範囲付きの共有スライスを使い、必要な場合に展開したバッファを作成する。 [MoonArrow の範囲検証](https://github.com/buildliming/MoonArrow/blob/8def3b84b78558d9a29ea46f318819f95252fac4/binary.mbt) [MoonArrow の列デコード](https://github.com/buildliming/MoonArrow/blob/8def3b84b78558d9a29ea46f318819f95252fac4/columns.mbt) [arrow-rs の IPC reader](https://github.com/apache/arrow-rs/blob/2d598d23ac2dc0177d7ff014394933403967e13e/arrow-ipc/src/reader.rs)

## 列とバッファ

MoonArrow は `Int64` と `UInt64` を保つため、P0 の境界値スモークテストは全ターゲットで通過した。
デコード済みの固定幅列は、要素ごとに Option を持つ配列として実体化される。
body と各バッファの抽出は所有バイト列を作るため、入力バッファを共有した列ビューの実装には表現の変更が要る。 [MoonArrow の列型](https://github.com/buildliming/MoonArrow/blob/8def3b84b78558d9a29ea46f318819f95252fac4/types.mbt) [MoonArrow のバイト列処理](https://github.com/buildliming/MoonArrow/blob/8def3b84b78558d9a29ea46f318819f95252fac4/binary.mbt)

arrow-rs の `Buffer` は参照カウントで保持するメモリをスライス間で共有する。
Arrow JS の `Data` は型付き配列の `subarray` でバッファを共有する。
Arrow JS は 64 ビット整数に `BigInt64Array` と `BigUint64Array` を、Decimal に `Uint32Array` を使う。
P1 は最初から共有バッファを前提とする。
日時は単位と整数値を保持し、Decimal は精度、スケール、固定幅の整数表現を保持する。 [Arrow の物理レイアウト](https://arrow.apache.org/docs/format/Columnar.html#physical-memory-layout) [arrow-rs の Buffer](https://github.com/apache/arrow-rs/blob/2d598d23ac2dc0177d7ff014394933403967e13e/arrow-buffer/src/buffer/immutable.rs) [Arrow JS の Data](https://github.com/apache/arrow-js/blob/7a34e6812fba49fb732b78cc7aefbb0d2d38b274/src/data.ts) [Arrow JS の型](https://github.com/apache/arrow-js/blob/7a34e6812fba49fb732b78cc7aefbb0d2d38b274/src/type.ts)

| 構成要素 | 責務 |
| --- | --- |
| `Buffer` | 共有可能なバイトバッファを所有する。 |
| `BufferView` | `offset` と `length` で元バッファの一部を参照する。 |
| `ValidityBitmap` | 妥当性を表すビット列を部分参照する。 |
| `ArrayData` | Arrow の物理レイアウトに従い、値、オフセット、妥当性、子列のバッファを組み合わせる。 |
| `Array` | `ArrayData` に対する型付きの列アクセスを提供する。 |
| `RecordBatch` | スキーマと列の集合を保持する。 |
| IPC | メモリモデルから分離し、フレームと列バッファを相互変換する。 |
| FlatBuffers | 対応ターゲットと検証機能を確認し、既存ライブラリの利用可能性を評価する。 |
| Compute | Core と IPC から分離する。 |

## ホストとの境界

P0 の製品モジュールは `src/` をソースとし、プローブと外部依存は `conformance/` に置く。
PyArrow との比較では 64 ビット整数、Decimal、日時の整数値を文字列として運び、浮動小数点は NaN を同値としたうえでビット表現を照合する。
スキーマと各フィールドのカスタムメタデータは、IPC の FlatBuffers を直接読み、順序、重複キー、空文字列、未設定の値を区別する。
File は先頭メッセージとフッターのフィールド名とメタデータを照合する。
メッセージとフッター自体のカスタムメタデータはこの照合の対象外とする。
PyArrow が拒否する未設定値も Reader と Core では保持する。
Writer は相互運用性を優先し、未設定値を `Unsupported` として拒否する。
旧 Interval の値は、PyArrow の Python 配列 API が型を公開していないため、検証済みのバッチから Arrow C Data Interface を通して読み出す。
P1 の Core はバイト列と列バッファを受け取り、ファイル、プロセス、Node.js、C Data Interface の接続はホスト側で扱う。
MoonArrow のコードを転用する場合は、元の著作権表示と MIT ライセンス文を保持する。 [Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html) [MoonArrow のライセンス](https://github.com/buildliming/MoonArrow/blob/8def3b84b78558d9a29ea46f318819f95252fac4/LICENSE)

## ARROW-002 の Core API

`Buffer` は不変の `Bytes` を保持する。
`BufferView` は元のバッファとバイト範囲を、`Bitmap` はバイトビューとビット範囲を保持する。
どちらのスライスも範囲だけを更新する。
`ValidityBitmap` は、ビットマップが省略された場合に全要素が有効な状態を表現する。

`DataType` のネスト型は順序付きの子フィールドを持つ。
`Schema` と `Field` は宣言順、同名フィールド、メタデータの重複キーと未設定値を保持する。
コレクションは `ReadOnlyArray` を使い、構築時に検証した構造を参照先から変更できないようにする。

`ArrayData` は論理オフセットと長さ、任意の妥当性ビットマップ、物理順のデータバッファ、子配列と辞書を保持する。
構築時に必要なスロットの数と幅、子配列の型、可変長オフセット、辞書インデックスなどを検証する。
物理レイアウトの整数はリトルエンディアンとして読み取る。
UTF-8 の正当性や Decimal の各値の精度など、論理値の完全な検証はこの構築処理の対象外とする。
`ArrayData` のスライスはバッファや子配列を共有し、論理的な参照範囲だけを変える。 [Arrow の物理メモリレイアウト](https://arrow.apache.org/docs/format/Columnar.html#physical-memory-layout)

### ネスト型のオフセット

配列の論理インデックスを `i` とすると、親配列のバッファは `p = parent.offset + i` の位置を参照する。
子配列を選択して得たインデックス `j` は子配列の論理先頭を基準とする。
子配列自身のバッファを参照するときに `child.offset + j` を使う。
スライスは親の `offset` と `length` を更新し、子や辞書のビューはそのまま保持する。

| 型 | 子配列の参照位置 |
| --- | --- |
| Struct | 各子の `j = p`。 |
| FixedSizeList | 子の範囲は `[p × list_size, (p + 1) × list_size)`。 |
| List / LargeList | 親のオフセットバッファの `p` と `p + 1` で子の範囲を定める。 |
| ListView / LargeListView | 親の `p` から子の開始位置と長さを取得する。 |
| Map | List と同じ方式で entries を参照し、entries の Struct が key と value の位置を決める。 |
| DenseUnion | 親の `p` の型 ID で子を選び、同じスロットの値オフセットをその子の `j` に使う。 |
| Dictionary | 親の `p` に格納した値を、辞書ビューの論理インデックス `j` として使う。 |
| RunEndEncoded | run-end 子ビューの値から `p` を超える最初の run を選ぶ。その run の論理インデックスを values 子ビューに適用する。 |

REE の親の `offset + length` は空配列でも run-end 型の最大値以下とする。
run が存在する場合は、空スライスの位置も最後の run end 以下とする。
全 run の子ビューは独立したオフセットを持つ。 [Arrow C++ の REE 境界検証](https://github.com/apache/arrow/blob/apache-arrow-26.0.1/cpp/src/arrow/util/ree_util.cc#L197-L253)

`DataType::run_end_encoded` は標準名の `run_ends` と `values` を持つ型を構築する。
`values` の null 許容とメタデータは呼び出し元のフィールドから引き継ぐ。
明示的に `RunEndEncoded` を構築した場合は、Core は指定されたフィールド名を保持する。
将来の IPC Writer は REE を出力する境界で標準名を検証する。
Map などの他のネスト型には REE の命名規則を適用しない。 [Arrow の Run-End Encoded Layout](https://arrow.apache.org/docs/format/Columnar.html#run-end-encoded-layout)

## ARROW-003 の型付きアクセス

`PrimitiveArray`、`BinaryArray`、`StringArray`、`DecimalArray`、`TemporalArray` は `ArrayData` のビューを保持し、`get` で指定された値を読む。
NULL は `None`、範囲外は `Invalid` として扱う。
整数は `Int64` または `UInt64`、Decimal は固定幅の二の補数から復元した任意精度整数とスケールで返す。
日時は型の単位とタイムゾーンを維持し、整数の ticks を返す。

`NestedArray` は要素または子の `ArrayData` を共有スライスとして返す。
`ArrayData::is_physically_null` は自分の妥当性ビットを読み、Null 型では常に真を返す。
`is_logically_null` は、辞書の参照先、Union で選択された子、または REE で選択された run の値まで辿る。
List や Struct 自体の論理 NULL は親の妥当性で決まるため、子に NULL があっても親は有効になり得る。 [Arrow C++ ArrayData](https://github.com/apache/arrow/blob/apache-arrow-26.0.1/cpp/src/arrow/array/data.h)

`RecordBatch::new` は列の順序、型、行数と、トップレベルの非 null 許容フィールドの物理 NULL を検証する。
`RecordBatch::validate_full` は列の論理値と、同じトップレベルのフィールドの論理 NULL を検証する。
辞書インデックスの妥当性ビットと参照先の妥当性は別に保持する。
行スライスでは各列のバッファを共有する。

`ArrayBuilder` はスカラーを一つずつ受け取り、データ、オフセット、妥当性のバッファを構築する。
`finish` の出力は後続の追加操作から独立したスナップショットとなる。
ネスト型は検証済みの子配列と物理バッファを `ArrayData::new` に渡して組み立てる。

文字列は厳密に UTF-8 をデコードし、Decimal は非スケール整数を宣言精度と照合する。
Date64 は日単位の整合性を、Time は時刻単位に応じた一日内の範囲を検証する。
型付きビューは取得した値を検証する。
`ArrayData::validate_full` は対象ビューの論理値に加えて、保持しているすべての子ビュー、辞書、REE の両子ビューを検証する。
親が参照していない位置も、保持された子ビューの範囲内なら検証する。
その子ビュー自身の範囲外にある物理バッファの前置部分と、葉の NULL スロットは読み取らない。

現在の PyArrow 差分検証は、PyArrow の生バッファを読み取って値と NULL 判定を照合し、その値を使った Builder の出力も PyArrow で再検証する。
今後は独立した論理値から直接 Builder を駆動し、Reader から独立した比較経路を追加する。

## ARROW-004 の IPC Reader

`f4ah6o/arrow/ipc` は IPC メッセージのフレーミング、FlatBuffers のメタデータ、フィールドノードと物理バッファの順に読み取る。
`StreamReader` は入力ビューを順次読み取り、`FileReader` はフッターの Block からバッチにアクセスする。
どちらも非圧縮の値バッファと妥当性ビットマップを入力の `BufferView` から切り出し、そのまま既存の `ArrayData` に渡す。
Reader は物理レイアウトを確認する。論理値と NULL を許さないフィールドの制約は、`RecordBatch::validate_full` で検証できる。

`mizchi/flatbuffers` の Reader API を確認した。
`ByteBuffer::from_bytes` が `Bytes` を `FixedArray` に変換し、低水準の読み取り API はその配列を直接参照する。
今回は、範囲とサイズを検証しながら共有ビューを辿れるよう、IPC が使用する FlatBuffers の操作を小さな内部パーサーとして実装した。
スキーマのフィールド名、メタデータのキーと値は、Core の所有型に変換する。
列の値バッファは入力のバイト列を保持する。 [mizchi/flatbuffers の評価対象](https://github.com/mizchi/flatbuffers.mbt/blob/729a3936ebaa3a74acc8228787889acc89837c4a/flatbuffers.mbt) [Arrow IPC の仕様](https://arrow.apache.org/docs/format/Columnar.html#serialization-and-interprocess-communication-ipc)

IPC V4 と V5 のメタデータ、旧式の長さプレフィックス、継続マーカー、EOS に対応する。
Timestamp のタイムゾーンは、空文字と未指定を同じ未指定として読み取る。
Stream の辞書は定義、辞書全体の置換、対応済みのスキーマにある Utf8・符号付き Int64 辞書への差分追記を扱う。
トップレベルとネストした列のどちらでも、すでに返したバッチは元の辞書を保持する。
File Reader は物理オフセット順にブロックを検証してから、フッターの辞書ベクター順にトップレベルとネストした列の Utf8・符号付き Int64 辞書の差分を適用する。
バッチ番号はフッターのレコードベクター順で、すべてのバッチは各 ID の最終辞書を参照する。
ベース辞書のない差分と、File 内で同じ ID に対する 2 回目の辞書全体の定義は `Invalid` とする。
追記の前に辞書の合計行数と値数を確認し、結合バッファのサイズとコピー量を計算する。
コピー量には一時バッファへの書き込みと不変バッファへのコピーの両方を含め、辞書 ID をまたいで入力全体で累積する。
Int64 の結合サイズは、NULL スロットを含む各スロットの 8 バイトに、NULL がある場合の妥当性ビットマップのバイト数を加えた値とする。
値バッファには NULL でマスクされたスロットのバイト列も保持し、IPC フレーム上のパディングは結合サイズに含めない。
ゼロ行の差分は検証し、既存の辞書バッファをそのまま使う。
非リトルエンディアン、辞書値内の辞書、妥当性ビットマップを持つ V4 Union、メッセージ固有のメタデータは `Unsupported` とする。
Utf8 と符号付き Int64 以外の辞書値に対する差分は `Unsupported` とする。
最初の辞書データより前でも、参照するキーがないゼロ行または全 NULL の辞書列は空の辞書で表現できる。
File のフッターメタデータは `FileReader.metadata` に保持する。
Reader はスキーマの深さとフィールド数、メッセージ数、メタデータと body のサイズ、バッチの行数と値数に上限を設ける。

製品のコーパス検証はスキーマと論理値を PyArrow と照合し、固定された旧形式の日時と Decimal では保存された整数値を比較する。
Union は選択した型コードも照合し、値が同じ場合や NULL の場合でも区別する。
プローブは全列で入力とのバッファ共有を確認する。
MoonArrow の参照ベースラインは別のテストと結果ファイルで管理する。 [製品 IPC Reader の測定結果](IPC_READER_CONFORMANCE.md)

## ARROW-005 の IPC Stream Writer

最初の実装は `write_stream(schema, batches)`。既存の Arrow メモリモデルから非圧縮の IPC V5 Stream を組み立てる。
スキーマを先に書くので、バッチなしのストリームも作成できる。
空のバッチと 0 列のバッチでも行数を保持する。
各バッチはストリームと同じスキーマでなければならず、論理値の完全検証を通してから書く。
最初は Null、Boolean、整数、32/64 bit オフセットの可変長バイナリと UTF-8 をサポートする。
スライスのビットマップは先頭ビットに詰め直し、可変長の値バッファを切り取り、オフセットをゼロ起点にする。
出力の上限は 64 MiB。スキーマとバッチには既定 Reader と同じ件数上限を適用する。

Writer の検証は、独立に構築した MoonBit のデータを PyArrow で解釈し、スキーマ、バッチ境界、論理値および順序付きメタデータを比較する。
Arrow C++ が読み取れるよう、フィールドとスキーマのカスタムメタデータは明示的な値を必要とする。空の値と重複キーは保持する。
File は次節の ARROW-006 で追加した。

## ARROW-006 の IPC File Writer

`write_file(schema, batches, metadata~)` は Stream と同じ Schema と RecordBatch のエンコーダを使う。
先頭と末尾のマジック、フッターのスキーマ、各バッチを指す Block の索引を追加する。
File 固有のフッターメタデータはスキーマと分けて指定できる。明示的な空の値は保持し、値の未設定は拒否する。
PyArrow の File Reader で、空ファイルとゼロ行を含む複数バッチを確認し、バッチ番号を逆順に指定してスキーマと値を照合する。

固定幅型の対応は次節の ARROW-007 で広げた。
辞書と圧縮は、この段階の File・Stream 共に未対応。

## ARROW-025 のネストした Utf8 辞書 File Writer

非圧縮 File のトップレベル `List<Struct<…>>` は、既存スカラーに加え、直接の Struct メンバーに Utf8 辞書を持てる。
トップレベルの辞書 ID はフィールド位置のまま保持する。
ネストした辞書には、トップレベルのフィールド数から始まる ID を、列と Struct メンバーの順に割り当てる。
同じ割り当てをヘッダーとフッターに使い、バッチがある File では ID ごとに一つの辞書フレームとフッターの Block を書く。

比較対象は各バッチに付属する辞書の論理ビューで、値の並び、NULL と空文字を比較する。
空の List、NULL の親、ゼロ行のバッチでも辞書を比較し、置換が必要な場合は `Unsupported` を返す。
インデックスは List のオフセットと Struct のビューで選択し、葉自体の妥当性ビットと、NULL の親に隠れた物理インデックスを保持する。

データのバッファを作る前に、選択した値数、辞書の行数、ノード・記述子、パディング込みのボディ、ヘッダーからフッターまでのメッセージ数と総バイト数を検査する。
[DuckDB-Wasm の採取と PyArrow の照合](conformance/duckdb-wasm/README.md)

## ARROW-026 のネストした Utf8 辞書 Stream Writer

非圧縮の通常の Stream Writer は ARROW-025 と同じ形と辞書 ID の割り当てを使う。
先頭バッチがゼロ行でも、各ネスト辞書の全体を先頭の RecordBatch より前に一度だけ書く。
トップレベルの Utf8 辞書は、変更があればそのバッチの前に全体を再出力する。
ネスト辞書を含む Stream では、辞書フレームとレコードフレームのメタデータ、パディング込みのボディ、EOS を含む総バイト数をバッファ確保前に検査する。
メッセージ上限は、スキーマ、辞書の初回定義と置換、全レコードを合算する。

## ARROW-035 の符号付き Int64 辞書 Stream 置換

非圧縮の通常の Stream Writer は、トップレベルの符号付き Int64 辞書をバッチごとに比較する。
直前の辞書と値・順序・妥当性が一致すれば再利用する。
変更があれば、末尾への追加や以前の辞書に戻る場合も、該当バッチの直前に同じ ID で辞書全体を `isDelta = false` で書く。
バッチのバッファを作る前に、新たに書く辞書フレームとレコードフレームのメッセージ数と総バイト数を既存の事前検査で数える。

## ARROW-030 の View Writer

非圧縮の IPC V5 File と Stream は、トップレベルの BinaryView と Utf8View を型タグ 23 と 24 で書き出す。
辞書差分を有効にする `write_stream_with_dictionary_deltas` は、トップレベルに View があるスキーマをバッチの有無にかかわらず出力前に `Unsupported` とする。
各バッチの `variadicBufferCounts` には、スキーマの深さ優先順で View 列ごとの個数を記録する。
長い値がある列は 1、インライン値と NULL だけの列やゼロ行バッチの View 列は 0 とし、View 列がないバッチではフィールドを省略する。

各 View の妥当性ビットと 16 バイトの記述子は、選択範囲を先頭にそろえて書き出す。
13 バイト以上の値は、記述子に先頭 4 バイト、バッファ番号 0、および列のペイロード内のオフセットを記録し、選択した範囲だけを行順にコピーする。
同じ範囲を選ぶ複数行も出力する回数分を計上する。
NULL の記述子、インライン値の余白、妥当性ビットの末尾、および 8 バイト境界へのパディングはゼロで埋める。
本文を作る前に、全列のパディング済み本文とレコードメタデータを共通のバッチ予算で検査し、Utf8View には既存の UTF-8 検証を適用する。

`scripts/ipc_view_writer_reference.py` は、PyArrow が生成した File と Stream を製品 Reader と Writer に通し、両形式への出力を PyArrow の値検証とバイト単位のレイアウト検証で照合する。
View と同じバッチにある Int64 列は、妥当性ビットと、NULL 行の物理値を含む選択範囲のデータバッファも照合する。
`--external-dir` に `view-file.arrow` と `view-stream.arrow` を含むディレクトリを指定すると、外部生成の IPC も同じ検証に通せる。

## ARROW-007 の固定幅型 Writer

Float16/32/64、Decimal32/64/128/256、Date、Time、Timestamp、Duration、Interval、FixedSizeBinary を同じ File・Stream Writer に追加した。
固定幅値はビット列をそのまま書くため、符号付きゼロ、正確な整数時刻、Decimal の桁を浮動小数点に変換しない。
書き出す前に各バッチの完全検証を行い、Timestamp では空のタイムゾーンを未設定として扱う。
4 ターゲットの独立 PyArrow 検証は、スライスの値と型、Float のビット列、旧 Interval の C Data 上の値も確認する。

## ARROW-008 の公式 IPC 書き戻し

固定された Apache Arrow コーパスの `1.0.0-littleendian` から、primitive、バッチなし、ゼロ行バッチ、datetime、decimal の File / Stream 各 5 件を選ぶ。
製品 Reader が全 10 入力のスキーマと値を PyArrow と照合した後、製品 Writer に元と同じ形式で書き戻す。
File では Reader から取得したフッターメタデータも Writer に渡す。
成功出力は PyArrow で完全検証し、順序付きメタデータ、NULL、値、Float のビット列、バッチ境界を元の入力と比較する。
バッチなし `[]` と 0 行のバッチが 3 個ある `[0, 0, 0]` を区別する。元の IPC と同一バイト列になることは要求しない。

4 ターゲットとも primitive 系の 6 件は成功した。旧 datetime の 2 件は Date64 が日単位でないため、旧 decimal の 2 件は値が宣言精度を超えるため、Writer がそれぞれ規定どおり `Invalid` を返す。
これらは Reader の互換読み込み成功とは別に `EXPECTED_INVALID` として数える。期待する Writer のエラー種別・段階・理由を固定し、デコード失敗、他の拒否、予期しない成功はいずれも CI を失敗にする。
旧データへの Reader 側の例外を Writer 検証に適用しない。
既存の独立 Writer フィクスチャは残しており、この検証はコーパス全体の Writer 対応を示すものではない。
View、ネスト型、辞書、圧縮の未対応範囲は、利用経路に必要なものから分けて扱う。

## ARROW-010 の LZ4 IPC Reader

[Arrow の Message.fbs](https://github.com/apache/arrow/blob/apache-arrow-26.0.1/format/Message.fbs) で定義される
`BodyCompression` の `BUFFER` 方式を、File と Stream の共有バッチデコーダーで扱う。
`LZ4_FRAME` と `ZSTD` は同じメタデータの判定とサイズの事前検査を通る。
Wire のサイズ制限に加え、RecordBatch または DictionaryBatch の全バッファについて
復号後のサイズを事前合算し、`ReadLimits.max_body_bytes` を超える場合は出力を確保する前に
`LimitExceeded` を返す。この上限はメッセージ単位で、File または Stream 全体の保持量を制限しない。

長さ 0 の Wire バッファと、長さプレフィックスが `-1` の非圧縮バッファは入力のビューを返す。
他は長さプレフィックスを出力上限とし、LZ4 の通常フレームがちょうど 1 個で、
出力長と消費入力長が宣言に一致する場合のみ採用する。
不正なチェックサム、破損、途中打ち切り、余分なバイトと長さ不一致は `Invalid`。
未対応の圧縮方式やコーデックは `Unsupported`。

LZ4 には [gaato/lz4 0.1.1](https://mooncakes.io/docs/gaato/lz4@0.1.1) のストリーミング
`Decoder(until=EndOfMember)` を使う。Native、JS、Wasm、Wasm GC で動作し、
呼び出し側の固定長出力と最大 256 KiB のデコーダーウィンドウで動く。
固定版パッケージのライセンスは Apache-2.0。配布物に含まれる LZ4 ベースの
エンコーダー部分は BSD 2-Clause (`LICENSE-lz4`) であり、この Reader はその部分を呼び出さない。

| Mooncakes 配布物 | SHA-256 |
| --- | --- |
| gaato/lz4 0.1.1 | `8baa5039a48ac9633f72e8d3e1d7e971a2f881fefd72cdca1f1c106cc609af8a` |
| gaato/codec 0.1.2 | `e433fcba6a464c542c09b3f62eb821938ef501a2388d91ac31718e1cf6af1294` |
| gaato/codec_bytes 0.1.3 | `e63c0329804c5023285fa8b52afee055e3d39b2c207f5eec3f49eaa37fc7c353` |

公式コーパスでは通常の LZ4 と、非圧縮扱いのバッファを含む LZ4 について、それぞれ File / Stream
を PyArrow と照合する。追加の製品テストでは既定設定で生成した PyArrow Feather V2 の
実際の LZ4 フレームを確認し、非圧縮出力と同じ値・スキーマに復号されることを確認する。

## ARROW-011 の ZSTD IPC Reader

[gaato/zstd 0.6.1](https://mooncakes.io/docs/gaato/zstd@0.6.1) のストリーミング
`Decoder(until=EndOfInput, max_window_bits=27)` に固定長の出力を渡す。
ZSTD の参照デコーダーの既定値に合わせ、履歴バッファを拡張する前に各フレームの
ウィンドウを検査する。128 MiB を超える場合は `LimitExceeded` を返す。
出力長は IPC のプレフィックスと一致し、入力は末尾まで消費される必要がある。
ZSTD は複数の通常フレームを連結でき、正規のスキップ可能フレームも消費する。
チェックサムがあれば検証する。破損、切り詰め、余分なバイト、長さ不一致は `Invalid`。
外部の ZSTD 圧縮辞書を要求するフレームは `Unsupported`。

Mooncakes の配布 ZIP の SHA-256 は
`d7c6532d73060d1c3579b8df4f5e615a2892bffed6c0918e0994e9ab46a7821a`。
パッケージは Apache-2.0。
同梱の `NOTICE` は、上流のテストベクトルと一部のエンコーダー実装に
BSD ライセンスが適用されることを記録している。
Reader はデコーダーを使用し、`gaato/codec 0.1.2` と `gaato/codec_bytes 0.1.3` は LZ4 と共有する。

公式コーパスの ZSTD 4 件に加え、PyArrow 26.0.1 で ZSTD を明示した Feather V2 File と
IPC Stream を生成する。コーデックと実フレームを確認し、非圧縮出力と値・スキーマを照合する。
