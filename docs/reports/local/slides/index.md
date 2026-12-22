# 発表用ビジュアル一覧

すべてこのディレクトリ以下。機密情報（トークン・パスワード・kubeconfig）は含みません。
「公式」= 監視なしで取った v4 再測定（`results/local/`）。「参考」= 説明用に別途取った実行（数値は公式ではない）。

## 1. 時系列グラフ（16:9, 大きい文字, A と B を重ねて表示）— 公式データ

| ファイル | 内容 | run |
|---|---|---|
| `ts_spike.png` | **発売開始スパイク**: 0→4,000 rps（2 秒）での 1 秒ごとの成功 201/s・売切 409/s、p50/p99、エラー率。どちらも約 5 秒で完売 | A-r2-spike4000-rep1 / B-r2-spike4000-rep1 |
| `ts_dbstop.png` | **DB 停止**: 灰色 = DB 停止〜復帰。A は販売が 0 になりエラー 100%（5 秒タイムアウト）、B は 1,000 件/秒を維持。最下段は B の「DB 未反映の予約件数」（ポンプ滞留）が約 3.5 万件まで増えて復帰後に消える | A-r2-dbstop-rate1000-rep1 / B-…-rep1 |
| `ts_dbstop_A_ghost.png` | A の DB 停止の裏側: 上段はクライアントが見た 201 とエラー、下段は DB に実際にコミットされた件数。復帰直後に 1 秒あたり約 4,000〜6,700 件が一気にコミット（タイムアウト後の ghost 予約） | A-r2-dbstop-rate1000-rep1 |
| `ts_kill.png` | **PU / API を kill -9**（点線 = 20 秒時点）: B は約 10〜15 秒 p99 が悪化して回復、A は約 5〜8 秒 | A-r2-kill-rate1000-rep1 / B-…-rep1 |

## 2. Pod ごとの CPU・メモリの時間変化（cgroup を 1 秒ごとに採取）— 公式データ

| ファイル | 内容 | run |
|---|---|---|
| `res_scale_r4.png` | 4 レプリカ・最大負荷（256 VU）。A: PostgreSQL が 2 コア上限に張り付く。B: PU が各 1 コア上限、PG はほぼ遊んでいる | A-r4-vus256-rep1 / B-r4-vus256-rep1 |
| `res_hotkey_r4.png` | ホットキー（90% が 1 公演, 4 レプリカ）の CPU・メモリ | A-r4-hot90-vus256-rep1 / B-… |
| `res_dbstop.png` | DB 停止シナリオ。点線 = 停止・再開。B の PG は停止中に CPU 0、復帰後に writer が追いつく | A/B dbstop rep1 |
| `res_kill.png` | kill シナリオ。kill した Pod の CPU が落ちて再起動で復帰 | A/B kill rep1 |

## 3. ターミナル風スクリーンショット（`term/`）— 参考（bench/tools/showcase.sh の実出力を描画）

| ファイル | 内容 |
|---|---|
| `term/k6_summary_dbstop.png` | k6 の終了時サマリ: B（SBA）で PostgreSQL を止めた 60 秒の run。`http_req_failed 0.00%`、p99 3.47 ms |
| `term/k6_summary_kill.png` | k6 の終了時サマリ: B で PU を kill -9 した run。`res_failed 37`（0.09%） |
| `term/kubectl_pods_scaling.png` | `kubectl get pods`: PU を 2 → 4 台に増やす様子（0/1 → 1/1）と Hazelcast の `Members {size:4}` |
| `term/kubectl_pods_kill.png` | `kubectl get pods`: JVM を kill -9 → 0/1（RESTARTS 1）→ 約 7 秒で 1/1（Ready）に戻る |
| `term/redpanda_lag.png` | `rpk group describe writer`: DB 停止中に TOTAL-LAG が増え、復帰後に 0 に戻る（詳細版） |
| `term/redpanda_lag_timeline.png` | 同上の要約: 0 → 10,256 → 20,420 → 23,772 → 0 |
| `term/writer_stats.png` | データライターの `/stats`（consumed = inserted、duplicates 0、dbErrors = DB 停止中のリトライ回数） |
| `term/scaledown_data_loss.png` | **PU を 4 → 2 台へ同時に減らすとグリッドから 38 公演が消える**（62/100、該当公演は 503）。`/admin/reload` で 100 に復旧 |

## 4. Grafana ダッシュボード「SBA チケット販売」（`grafana/`）— 参考（監視ありの再実行。公式値ではない）

1920x1080。各 run の時間範囲を表示。パネル: req/s、p50/p99、エラー率（k6 remote write）、Pod CPU・メモリ、writer の滞留（Redpanda の max_offset − committed_offset）、PostgreSQL の TPS と実行中クエリ数、HAProxy の応答コード。

| ファイル | 内容 |
|---|---|
| `grafana/grafana_spike_A.png`, `_B.png`, `_A_then_B.png` | スパイク（A、B、A に続けて B を同じ画面に） |
| `grafana/grafana_kill_A.png`, `_B.png`, `_A_then_B.png` | PU / API kill -9 |
| `grafana/grafana_dbstop_A.png`, `_B.png`, `_A_then_B.png` | PostgreSQL 停止（B はラグが増えて消える） |

## 再生成

```bash
# 出力先を分けて作り、確認してからこのディレクトリに置き換える（k3s ホスト上で）
python3 bench/analysis/slides.py results/local results/runs/slides                          # 1, 2
bash bench/tools/showcase.sh && bash bench/tools/render-text-shots.sh                       # 3（約 5 分。他の測定と同時に動かさない）
bash bench/tools/scaledown-demo.sh                                                          # 3 の scaledown_data_loss
python3 deploy/monitoring/grafana_shots.py local results/local results/runs/slides/grafana  # 4（監視を有効にし、showcase.sh の後）
```
