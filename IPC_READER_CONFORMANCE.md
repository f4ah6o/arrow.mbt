# 製品 IPC Reader の互換性

判定は PyArrow との値・スキーマ照合と、異常入力に対する Reader の動作に基づく。
MoonArrow の測定結果は参照ベースラインに記録する。 [MoonArrow の参照ベースライン](CONFORMANCE.md)

- MoonBit コンパイラ `1.0.0-rc1+3c0520448`
- PyArrow `26.0.1`
- arrow-testing `5a26d35785ff8761e56d79eebff971f6f737e18c`

## 公式正常系

| Target | Total | PASS | FAIL | UNSUPPORTED |
| --- | ---: | ---: | ---: | ---: |
| native | 182 | 131 | 0 | 51 |
| js | 182 | 131 | 0 | 51 |
| wasm | 182 | 131 | 0 | 51 |
| wasm-gc | 182 | 131 | 0 | 51 |

## クラッシュ回帰

| Target | Total | Decoded | Invalid | Unsupported | LimitExceeded | FAIL |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| native | 137 | 0 | 123 | 14 | 0 | 0 |
| js | 137 | 0 | 123 | 14 | 0 | 0 |
| wasm | 137 | 0 | 123 | 14 | 0 | 0 |
| wasm-gc | 137 | 0 | 123 | 14 | 0 | 0 |

## 将来メタデータバージョン

| Target | Total | PASS | FAIL |
| --- | ---: | ---: | ---: |
| native | 1 | 1 | 0 |
| js | 1 | 1 | 0 |
| wasm | 1 | 1 | 0 |
| wasm-gc | 1 | 1 | 0 |

Decoded はデコードと完全検証を通過したケース。
Invalid、Unsupported、LimitExceeded はデコード中の型付き拒否。

ケース別の結果は [製品ベースライン](conformance/ipc-baseline/) に記録する。
