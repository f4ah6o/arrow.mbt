# MoonArrow IPC 互換性ベースライン

このレポートは `scripts/conformance.py` が生成する。

- MoonBit コンパイラ `1.0.0-rc1+3c0520448`
- PyArrow `26.0.1`
- arrow-testing `5a26d35785ff8761e56d79eebff971f6f737e18c`
- MoonArrow `8def3b84b78558d9a29ea46f318819f95252fac4`

## 正常系 Reader 互換性

公式 IPC のスキーマと値を照合する。互換率の分母は正常系 182 件。

| Target | Total | PASS | FAIL | UNSUPPORTED | SKIP | 互換率 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| native | 182 | 67 | 1 | 114 | 0 | 36.8% |
| js | 182 | 67 | 1 | 114 | 0 | 36.8% |
| wasm | 182 | 67 | 1 | 114 | 0 | 36.8% |
| wasm-gc | 182 | 67 | 1 | 114 | 0 | 36.8% |

## 正常系 Writer 書き戻し互換性

読み取りが PASS の場合に同じ形式で書き戻し、PyArrow の厳密検証と値比較を行う。互換率の分母は SKIP を含む正常系 182 件。

| Target | Total | PASS | FAIL | UNSUPPORTED | SKIP | 互換率 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| native | 182 | 67 | 0 | 0 | 115 | 36.8% |
| js | 182 | 67 | 0 | 0 | 115 | 36.8% |
| wasm | 182 | 67 | 0 | 0 | 115 | 36.8% |
| wasm-gc | 182 | 67 | 0 | 0 | 115 | 36.8% |

## クラッシュ回帰と安全性

Decoded はデコードと全バッチの検証を完了した件数。Unsupported による拒否では、後段のデコード処理の安全性は未検証。FAIL はクラッシュ、時間超過、またはデコード後の検証エラーを含む。

| Target | Total | Decoded | Invalid | Unsupported | LimitExceeded | FAIL |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| native | 137 | 0 | 100 | 36 | 1 | 0 |
| js | 137 | 0 | 100 | 36 | 1 | 0 |
| wasm | 137 | 0 | 100 | 36 | 1 | 0 |
| wasm-gc | 137 | 0 | 100 | 36 | 1 | 0 |

## 将来バージョンの拒否

将来のメタデータバージョンを型付きエラーで拒否した場合に PASS とする。

| Target | Total | PASS | FAIL |
| --- | ---: | ---: | ---: |
| native | 1 | 1 | 0 |
| js | 1 | 1 | 0 |
| wasm | 1 | 1 | 0 |
| wasm-gc | 1 | 1 | 0 |

ケース別の判定と理由は固定ベースラインに収録する。

- [native](conformance/baseline/native.json)
- [js](conformance/baseline/js.json)
- [wasm](conformance/baseline/wasm.json)
- [wasm-gc](conformance/baseline/wasm-gc.json)

[入力のマニフェスト](conformance/manifest.tsv) には SHA-256 と旧フィクスチャ 16 件の列別検証例外を記録する。
