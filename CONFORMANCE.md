# IPC 互換性ベースライン

このレポートは `scripts/conformance.py` が生成する。

- MoonBit コンパイラ `1.0.0-rc1+3c0520448`
- PyArrow `26.0.1`
- arrow-testing `5a26d35785ff8761e56d79eebff971f6f737e18c`
- MoonArrow `8def3b84b78558d9a29ea46f318819f95252fac4`

## 読み取り

正常系 182 件、クラッシュ回帰 137 件、将来のメタデータバージョンの拒否 1 件を含む。
クラッシュ回帰と将来バージョンのケースでは、期待した拒否も PASS に含める。

| Target | Total | PASS | FAIL | UNSUPPORTED | SKIP |
| --- | ---: | ---: | ---: | ---: | ---: |
| native | 320 | 203 | 3 | 114 | 0 |
| js | 320 | 203 | 3 | 114 | 0 |
| wasm | 320 | 203 | 3 | 114 | 0 |
| wasm-gc | 320 | 203 | 3 | 114 | 0 |

## 書き戻し

正常系 182 件が対象。読み取りが PASS の場合に入力と同じ形式で書き戻し、PyArrow で照合する。

| Target | Total | PASS | FAIL | UNSUPPORTED | SKIP |
| --- | ---: | ---: | ---: | ---: | ---: |
| native | 182 | 65 | 0 | 0 | 117 |
| js | 182 | 65 | 0 | 0 | 117 |
| wasm | 182 | 65 | 0 | 0 | 117 |
| wasm-gc | 182 | 65 | 0 | 0 | 117 |

ケース別の判定と理由は固定ベースラインに収録する。

- [native](conformance/baseline/native.json)
- [js](conformance/baseline/js.json)
- [wasm](conformance/baseline/wasm.json)
- [wasm-gc](conformance/baseline/wasm-gc.json)

[入力のマニフェスト](conformance/manifest.tsv) には SHA-256 と旧フィクスチャ 16 件の検証例外を記録する。
