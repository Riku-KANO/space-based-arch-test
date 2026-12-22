# GKE 追試 コスト計画（asia-northeast1 / 東京）

作成: 2026-12-15 23:59 JST。上限 ¥3,000（ユーザー指定）、目標 ¥2,000 以下。

## 為替
- 1 USD = 161.87 JPY（frankfurter.app / ECB 参照レート 2026-12-14。https://api.frankfurter.app/latest?from=USD&to=JPY）
- 実際の請求は Google の換算レートになるため、見積もりに +50% の安全係数をかける。

## 単価（公式ページ、2026-12-15 取得。取得した価格データは results/gke/pricing/ に保存）
| 項目 | 単価 (USD) | 出典 |
|---|---|---|
| GKE クラスタ管理料 | $0.10 / クラスタ / 時間（無料枠 $74.40/月 が効く可能性あるが、効かない前提で計上） | https://cloud.google.com/kubernetes-engine/pricing |
| c2d-highcpu-2 Spot（東京） | $0.0146 / 時間（c2d-highcpu-4 の $0.0292 の半分。C2D は vCPU 比例） | https://cloud.google.com/spot-vms/pricing |
| c2d-highcpu-8 Spot（東京） | $0.0584 / 時間 | 同上 |
| c2d-standard-8 Spot（東京） | $0.07072 / 時間 | 同上 |
| c2d-standard-4 Spot（東京） | $0.03536 / 時間 | 同上 |
| pd-standard（東京） | $0.000063562 / GiB / 時間（$0.052/GiB 月） | https://cloud.google.com/compute/disks-image-pricing |
| pd-balanced（東京） | $0.000158904 / GiB / 時間（$0.13/GiB 月） | 同上 |
| 外部 IP / LB | 使わない（限定公開ノード、LoadBalancer Service なし）→ $0 | |
| ゾーン内通信 | 同一ゾーン内は無料 | https://cloud.google.com/vpc/network-pricing |

Spot 価格は「現在の Spot 価格」で変動する。on-demand の東京価格は公式ページの静的 HTML から取れなかったため、Spot のみで計画。

## 構成（ゾーン asia-northeast1-b、すべて Spot、限定公開ノード）
| プール | 台数 × マシン | 用途 | ディスク | $/時 |
|---|---|---|---|---|
| data（default） | 1 × c2d-standard-8 | PostgreSQL / Redpanda / writer / 成果物配布 | 30GB balanced | 0.0707 |
| mon | 1 × c2d-standard-4 | Prometheus / Grafana / postgres-exporter | 30GB balanced | 0.0354 |
| load | 4 × c2d-highcpu-8 | k6 ×2台、HAProxy ルーター ×2台 | 30GB balanced ×4 | 0.2336 |
| pu | 16 × c2d-highcpu-2 | PU / api-a（1ノード1Pod） | 30GB standard ×16 | 0.2336 |
| VM 小計 | | | | 0.5733 |
| ディスク | 480GiB standard + 180GiB balanced | | | 0.0591 |
| GKE 管理料 | | | | 0.10 |
| **合計** | | | | **0.732 $/時 ≒ ¥118.5/時** |

## 見積もり
- 予定稼働 3.5 時間: 0.732 × 3.5 = $2.56 ≒ ¥415
- 安全タイマーの上限 4 時間で強制削除: $2.93 ≒ ¥474
- 安全係数 ×1.5 をかけても ¥711 → 目標 ¥2,000、上限 ¥3,000 に十分収まる。
- クラスタ作成前後の数分（ノード起動・削除）も時間に含めて記録する。

## 改訂（2026-12-16 00:05 / 00:24 JST）
- 00:05 グローバル quota CPUS_ALL_REGIONS=32 vCPU に当たり、当初の 76 vCPU 構成は作れなかった。mon プールは 00:06–00:09 のみ存在して削除、監視は data ノードへ。
- 00:24 ユーザーが quota を 64 vCPU に引き上げ。確定構成（56 vCPU）:

| プール | 台数 × マシン | $/時 |
|---|---|---|
| data（default） | 1 × c2d-standard-8（PG / Redpanda / writer / 成果物配布 / Prometheus / Grafana） | 0.0707 |
| pu | 16 × c2d-highcpu-2（PU・api-a を1ノード1Pod） | 0.2336 |
| load | 4 × c2d-highcpu-4（HAProxy ×2台、k6 ×2台、各専用ノード） | 0.1168 |
| ディスク | 480GiB standard + 150GiB balanced | 0.0543 |
| GKE 管理料 | | 0.10 |
| **合計** | | **0.576 $/時 ≒ ¥93/時** |

- 見積もり: 安全タイマー上限（03:58 JST、作成から約4時間）まで動かしても 0.576×4 = $2.30 ≒ ¥373、安全係数×1.5 で ¥560。

## ランニングコスト記録（ノード時間 × 単価）
| 時刻 (JST) | 出来事 | 経過時間 | 累計見積 (USD) | 累計 (JPY) |
|---|---|---|---|---|
| 23:59–00:04 | クラスタ作成（control plane + data 1台） | 0.08h | 0.014 | ¥2 |
| 00:04–00:08 | data のみ（+ mon 00:06–09） | 0.07h | 0.013 | ¥4 |
| 00:08–00:24 | data + pu 8 + load 2（0.42 $/時） | 0.27h | 0.124 | ¥24 |
| 00:24– | data + pu 16 + load 4（0.576 $/時） | | | |
