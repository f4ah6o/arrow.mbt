# P1 に向けた IPC と列バッファの設計評価

## P0 の測定範囲

MoonArrow の固定リビジョンを `native`、`js`、`wasm`、`wasm-gc` で測定した。
各ターゲットの正常系 182 件は PASS 65 件、FAIL 3 件、UNSUPPORTED 114 件だった。
クラッシュ回帰 137 件と、将来のメタデータバージョンを拒否する 1 件はすべて PASS だった。
書き戻しは File 31 件と Stream 34 件が PyArrow で再読込でき、型と値が元の入力と一致した。 [ケース別の結果](conformance/baseline/) [集計](CONFORMANCE.md)

FAIL の 1 件は、旧 Stream のゼロ行バッチを短いオフセットバッファとして拒否したケースである。
残る 2 件は、File の Map 子フィールド名を MoonArrow が `some_entries` として保持し、PyArrow が `entries` に揃えたケースである。
Arrow の Map 定義は子フィールド名を強制していない。
P1 では、名前の保持と参照実装が採用する正規化の扱いを決めたうえで、その選択をケース別の期待値に反映する。 [Arrow の Schema.fbs](https://github.com/apache/arrow/blob/apache-arrow-26.0.1/format/Schema.fbs#L121-L155) [PyArrow が利用する C++ IPC 実装](https://github.com/apache/arrow/blob/apache-arrow-26.0.1/cpp/src/arrow/ipc/metadata_internal.cc#L381-L408)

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
P1 では、所有者と範囲を持つ共有バッファを基礎に、値、妥当性ビットマップ、オフセット、子列を型に応じて組み合わせる。
日時は単位と整数値を保持し、Decimal は精度、スケール、固定幅の整数表現を保持する。 [Arrow の物理レイアウト](https://arrow.apache.org/docs/format/Columnar.html#physical-memory-layout) [arrow-rs の Buffer](https://github.com/apache/arrow-rs/blob/2d598d23ac2dc0177d7ff014394933403967e13e/arrow-buffer/src/buffer/immutable.rs) [Arrow JS の Data](https://github.com/apache/arrow-js/blob/7a34e6812fba49fb732b78cc7aefbb0d2d38b274/src/data.ts) [Arrow JS の型](https://github.com/apache/arrow-js/blob/7a34e6812fba49fb732b78cc7aefbb0d2d38b274/src/type.ts)

## ホストとの境界

P0 の製品モジュールは `src/` をソースとし、プローブと外部依存は `conformance/` に置く。
PyArrow との比較では 64 ビット整数、Decimal、日時の整数値を文字列として運び、浮動小数点は NaN を同値としたうえでビット表現を照合する。
旧 Interval の値は、PyArrow の Python 配列 API が型を公開していないため、検証済みのバッチから Arrow C Data Interface を通して読み出す。
P1 の Core はバイト列と列バッファを受け取り、ファイル、プロセス、Node.js、C Data Interface の接続はホスト側で扱う。
MoonArrow のコードを転用する場合は、元の著作権表示と MIT ライセンス文を保持する。 [Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html) [MoonArrow のライセンス](https://github.com/buildliming/MoonArrow/blob/8def3b84b78558d9a29ea46f318819f95252fac4/LICENSE)
