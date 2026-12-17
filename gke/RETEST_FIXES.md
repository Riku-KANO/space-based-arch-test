# 再試験に向けた修正（ブランチ retest-fixes）

前回の GKE 試験で見つかった実装と手順の誤りを直したもの。GCP では未実行。手元では Hazelcast を埋め込みで動かすテスト（`cd app && gradle test`）だけを通している。

## 重大な誤り

| 誤り | 直し方 | 場所 |
|---|---|---|
| 予約の減算（EntryProcessor）に注文 ID がなく、再送・再実行で同じ注文が二度減算された | k6 が注文ごとに `requestId` を付け、同じ ID で再送する。PU は公演ごとに最近の ID と結果を値の中に持ち、同じ ID なら席を減らさず前回の結果を返す。ID は予約 ID にもなり、writer の `ON CONFLICT (id)` で DB も1件になる。A も同じ ID を予約 ID にし、既にあれば前回の結果を返す | `Grid.kt` `Reserve` / `Stock`、`Pu.kt`、`Baseline.kt`、`load.js` |
| 分断保護（split-brain protection）がなく、合流は既定の PutIfAbsent で売り越した | `HZ_MIN_CLUSTER`（過半数）に満たない側は書き込みを拒否（503 `no_quorum`）。合流は残り席の少ない側を残す `LowerRemainingMergePolicy` | `Pu.kt` `hzConfig`、`Grid.kt`、`run_gke.py` `size_env` |

## その他

| 内容 | 直し方 |
|---|---|
| 結果が分からない操作（応答前にメンバーが落ちた等） | `hazelcast.operation.fail.on.indeterminate.state=true`。503 `indeterminate` を返し、k6 が同じ ID で再送 |
| 障害検知の短縮が分断試験だけ | heartbeat 1秒・無応答10秒・合流10秒を全試験の既定にした（`HZ_PROPS` で上書き可） |
| 停止時に区画を渡さない | `shutdownhook.policy=GRACEFUL`、猶予60秒、PU の PodDisruptionBudget（1台ずつ） |
| 全台再起動時、Kafka に残る予約を待たずに DB から在庫を読んだ | 欠けた公演がある時だけ、writer の遅れ（consumer group lag）が0になるまで待ってから読む |
| A の DB 接続数が Pod 数に比例 | 合計を `A_POOL_TOTAL`（既定32）に固定し、台数で割る |
| CPU 上限1コアで APC=2 | A・B とも requests=limits 1.5コア、ヒープ1GiB |
| k6 が閉じたモデル（VU 固定）で、p99 が各インスタンスの最大 | `MODE=steps` で到着率を段階ごとに固定。全インスタンスのヒストグラムを足して p50/p99/p99.9 を出す。送れなかった要求（dropped）も失敗に数える |
| pump の件数が PU 再起動で消える | writer が Kafka から読んだ件数（`kafka_events`）を合計に使う |
| PG が emptyDir、Redpanda が dev-container（fsync なし） | どちらも pd-balanced 20GiB の PVC、dev-container をやめた |
| `create_cluster.sh` の load ノードが費用計画と違う | c2d-highcpu-4 に合わせた |

## 残っている制約

- 重複を覚えておくのは公演ごとに直近30秒・最大1万件（`DEDUP_WINDOW_S`、`DEDUP_MAX`）。人気公演に集中する試験では1万件が数秒分にしかならないので、その場合は `DEDUP_MAX` を上げるか、`evictedEarly` を確認する。
- 分断を 2対2 で起こすと、過半数（3）に届く側がないため両側とも販売を止める。売り越しは起きないが、その間は全部失敗になる。1対3 は `PART_MINORITY=1`。
- A の重複確認と、PVC・Redpanda の起動はまだ実機で確かめていない。
