# sba-ticket: スペースベースアーキテクチャ（SBA）vs PostgreSQL 行ロック — チケット先着販売の実機検証

人気ライブのチケット先着販売（スパイク / ホットキー / 売り過ぎ禁止）を、Kotlin（Ktor 3）で 2 通りに実装して比べたものです。

- **A（基準）**: ステートレスな API。予約ごとに PostgreSQL の `SELECT ... FOR UPDATE`。
- **B（SBA）**: 処理ユニット（PU）= API + 組み込み Hazelcast。残席は IMap（公演 ID で分割, backup 1）を EntryProcessor で原子的に減算。予約イベントは Redpanda（データポンプ）→ データライター → PostgreSQL。起動時にデータリーダーが DB から残席を読み込む。

結果と考察は **[REPORT_JA.md](REPORT_JA.md)**。集計表は `results/summary.md`、グラフは `charts/`、発表用の画像は `results/charts/slides/`（`index.md` に一覧）。

## ディレクトリ

| パス | 内容 |
|---|---|
| `app/` | Kotlin ソース（1 つのジャー。`ROLE=baseline\|pu\|writer` で役割を選ぶ） |
| `k8s/` | namespace `sba-bench` のマニフェスト（PostgreSQL, Redpanda, writer, PU, A の API, HAProxy ルーター） |
| `sql/schema.sql` | DB `sba_a` / `sba_b` のスキーマ |
| `bench/k6/load.js` | k6 スクリプト（`MODE=rate\|vus\|spike`, ホットキー比率） |
| `bench/run.py` | オーケストレータ（スケール、ウォームアップ、初期化、k6、障害注入、CPU/メモリ採取、整合性検査） |
| `bench/analyze.py` | `results/**/result.json` → `results/summary.md` と `charts/*.png` |
| `bench/slides.py` | 発表用の 16:9 時系列グラフ |
| `bench/showcase.sh`, `bench/termshot.py`, `bench/render_text_shots.sh` | ターミナル風スクリーンショットの採取と描画 |
| `monitoring/` | Prometheus + Grafana（namespace `monitoring`）。ダッシュボード「SBA チケット販売」 |
| `results/` | 生データ。`results/<group>/` = 1 回目の掃引（v1）、`results/v2/<group>/` = 再測定（公式値）、`results/showcase_mon/` = 監視あり（参考） |
| `results/PROGRESS.md` | 作業ログ |

## 再現手順

前提: `/workspace/k8s-research` の k3s が起動していること（`/workspace/k8s-research/scripts/k3s-ctl.sh status`）。

```bash
cd /workspace/sba-ticket
bash scripts/install-tools.sh                      # JDK 21 / Gradle 9.9.4 / k6 を /workspace/tools に展開（apt 不使用）
python3 -m venv /workspace/tools/pyenv && /workspace/tools/pyenv/bin/pip install matplotlib numpy pandas pillow

# 1. ビルド（Pod は app/build/install/sba-ticket を hostPath でマウントするのでイメージのビルドは不要）
(cd app && JAVA_HOME=/workspace/tools/jdk-21 /workspace/tools/gradle-9.9.4/bin/gradle --no-daemon installDist)

# 2. デプロイ
source /workspace/k8s-research/scripts/env.sh      # KUBECONFIG を検証クラスタへ
kubectl apply -f k8s/00-namespace.yaml -f k8s/10-postgres.yaml -f k8s/20-redpanda.yaml
kubectl -n sba-bench wait --for=condition=Ready pod --all --timeout=300s
for db in sba_a sba_b; do PGPASSWORD=bench psql -h 172.30.0.2 -p 30432 -U bench -d $db -f sql/schema.sql; done
kubectl apply -f k8s/30-writer.yaml -f k8s/40-pu.yaml -f k8s/50-api-a.yaml -f k8s/45-router.yaml

# 3. 測定（長時間。detached で起動して out.log を見る。例: /workspace/jobs/sba-bench-*）
export RES_DIR=/workspace/sba-ticket/results/v2 S2_RATE=4000 S4_RATE=1000 S5_RATE=1000
/workspace/tools/pyenv/bin/python bench/run.py s1scale s3 s2 s5 s4 s1lat
#   グループ: s1scale（1/2/4 レプリカ）, s3（ホットキー）, s2（スパイク）, s5（DB 停止）, s4（kill -9）, s1lat（固定 RPS の掃引）
#   REPS=3（既定）。終わった run はスキップされるので再実行で再開できる。やり直すなら results/v2/<group>/<run> を消す。
#   RID_FILTER='rep1' のように run id を正規表現で絞れる。

# 4. 集計とグラフ
/workspace/tools/pyenv/bin/python bench/analyze.py   # -> results/summary.md, charts/*.png
/workspace/tools/pyenv/bin/python bench/slides.py    # -> results/charts/slides/*.png
bash bench/showcase.sh && bash bench/render_text_shots.sh   # ターミナル風スクリーンショット

# 5. 監視スタック（任意。測定中は動かさないこと）
bash monitoring/enable.sh                            # Prometheus + Grafana + exporters（Grafana は NodePort 30300）
bash monitoring/showcase_mon.sh && /workspace/tools/pyenv/bin/python monitoring/grafana_shots.py

# 6. 後片付け（重いワークロードを 0 に。マニフェストは残る）
kubectl -n sba-bench scale deploy --all --replicas=0
```

エンドポイント（ノード IP 172.30.0.2）: A `:30080`、B `:30081`（どちらも HAProxy ルーター経由）、writer の統計 `:30082/stats`、PostgreSQL `:30432`（ベンチ専用の user/password `bench`）、HAProxy の統計 `:30404/stats`。

API（A と B で共通）:

```
POST /reservations  {"showId":1,"userId":42,"qty":2}  -> 201 {"reservationId":..., "remaining":...} | 409 sold_out | 404 | 503
GET  /shows/{id}                                       -> {"showId":1,"remaining":...}
```

B だけの管理用: `GET /admin/grid`, `GET /admin/stats`, `POST /admin/reload`（データリーダーを再実行）, `POST /admin/resetstats`。

## この box 固有の注意

- kube-proxy が「エンドポイント 2 つ以上の Service」を iptables に書けません（`iptables-restore` 失敗）。放置するとクラスタ全体の Service 更新が止まるため、複数 Pod は HAProxy（headless Service の DNS を解決）で振り分けています。Service は常にエンドポイント 1 つです。
- 障害注入は `sudo kill -9`（JVM）と `kubectl scale deploy/pg --replicas=0/1`。
- すべて 1 台の 8 vCPU / 16GB を共有（k6・HAProxy・PostgreSQL・Redpanda・他ボットの作業を含む）。絶対値ではなく A/B 比とスケーリングの傾向を見てください。
