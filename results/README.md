# 測定結果

| ディレクトリ | 内容 | レポート |
|---|---|---|
| `local/` | k3s 1 台での公式の測定（2026-12-15、78 回）。`showcase_mon/` は監視つきの参考実行、`diag/` は原因調査の記録 | [local](../docs/reports/local/README.md) |
| `gke/` | GKE での測定（2026-12-16、33 回） | [gke](../docs/reports/gke/README.md) |
| `gke-faults/` | GKE での障害テスト（6 回） | [faults](../docs/reports/gke/faults.md) |
| `runs/` | `bench/run.py` の新しい結果。Git には入らない | |

どれも**修正前のコード**の結果です（[既知の問題と対応](../docs/known-issues.md)）。

`<グループ>/<実行>/` の中身:

| ファイル | 内容 |
|---|---|
| `result.json` | 1 回の実行のまとめ（速度、整合性の検査、障害の時刻、CPU） |
| `k6_summary*.json` | k6 の出力そのまま（負荷生成 1 台につき 1 つ） |
| `timeline.csv` | 1 秒ごとの成功・売り切れ・エラーの件数と応答時間（障害とスパイクの実行のみ） |
| `dbrows.csv`、`lag.csv`、`persist.csv` | 1 秒ごとの DB 上の販売件数、DB 反映の遅れ、DB に入った件数 |
| `resources.csv`（local）、`cpu.json`（gke） | Pod ごとの CPU とメモリ |

`result.json` で見るところ: `oversell_qty`（売り越した席、0 が正しい）、`lost_qty`（正の数は「成功と答えたのに DB に無い」席、負の数は「失敗と答えたのに売れていた」席）、`grid_vs_db_qty`（グリッドでは減ったのに DB に無い席）、`dup_ids`（二重の予約、0 が正しい）。

表とグラフは生データから作り直せます。`make test-bench` は、公開した数字がいまのコードでも再現することを確かめます。

```bash
make analyze STUDY=local     # results/runs/analysis/local/ に summary.md とグラフを書く
```
