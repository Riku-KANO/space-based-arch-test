# 再現手順

| やりたいこと | 必要なもの | 時間 |
|---|---|---|
| [1. 手元で動かして正しさを確かめる](#1-手元で動かす) | Docker、Python 3.9 以上 | 数分 |
| [2. 公開した数字を生データから作り直す](#2-公開した数字を作り直す) | Python 3.9 以上 | 1 分 |
| [3. ノート PC の上の Kubernetes で測定スクリプトを試す](#3-kind-で試す) | Docker、kind、kubectl | 10 分 |
| [4. k3s 1 台で測る](#4-k3s-で測るローカルのレポート)（ローカルのレポート） | Linux の専用ホスト（8 vCPU、16 GB） | 2 時間ほど |
| [5. GKE で測る](#5-gke-で測るgke-のレポート)（GKE のレポート） | Google Cloud のプロジェクト | 3 時間ほど。**費用がかかる** |

## 1. 手元で動かす

```bash
make up          # ビルドして起動（初回は数分）
make verify      # 正しさの検査: 重複注文、売り切れ、PU の強制終了（1 分ほど）
make verify-all  # 停止、ネットワーク分断、DB 停止も加える（2 分ほど）
make down        # 片付け（データも消える）
```

A は http://localhost:28080、B は http://localhost:28081 です。

```bash
curl -X POST localhost:28081/reservations -d '{"requestId":"11111111-1111-4111-8111-111111111111","showId":1,"userId":42,"qty":2}'
```

同じコマンドをもう一度実行すると `"replay":true` が付き、席は減りません。

`make verify` は、送った注文を 1 件ずつ記録し、DB の予約とグリッドの残席に突き合わせます。何を確かめているかは [既知の問題と対応](known-issues.md) にあります。設定を弱めると、検査が失敗する様子も見られます。

```bash
HZ_MIN_CLUSTER=0 docker compose up -d && python3 e2e/verify.py partition   # 分断保護なし → 売り越す
docker compose up -d                                                      # 元に戻す
```

単体テストは `make test-app`（JDK 21。なければ Gradle が取得します）です。1 台で全部を動かす環境なので、速さの比較には使えません。

## 2. 公開した数字を作り直す

```bash
python3 -m venv .venv && . .venv/bin/activate && pip install -r bench/requirements.txt
make test-bench               # 生データから計算し直し、公開した表と一致することを確かめる
make analyze STUDY=local      # 表とグラフを results/runs/analysis/local/ に書く（gke、gke-faults も同様）
```

## 3. kind で試す

```bash
deploy/k8s/deploy.sh kind                                   # クラスタ sba を作って入れる
SMOKE_VUS=32 python3 bench/run.py --target kind dedup smoke
kind delete cluster --name sba
```

`dedup` は、同じ注文を 3 回送って 1 件だけ売れることを確かめます。`smoke` は A と B に 15 秒ずつ負荷をかけます。小さなメモリで動かすので、数字に意味はありません。Docker に 4 GB ほどの空きメモリが必要です。

## 4. k3s で測る（ローカルのレポート）

k3s が動いている Linux ホストの上で実行します。`psql`、cgroup v2、`kill -9` のための `sudo` が必要です。

```bash
bench/tools/install-tools.sh ~/tools        # JDK 21 と k6 を展開する（なければ）
export JAVA_HOME=~/tools/jdk-21 K6_BIN=~/tools/k6/k6 SBA_HOST=<ノードの IP>

deploy/k8s/deploy.sh k3s                    # ビルドして入れる
python3 bench/run.py dedup verify           # 先に正しさを確かめる
export S2_RATE=4000 S4_RATE=1000 S5_RATE=1000
python3 bench/run.py s1scale s3 s2 s5 s4 s1lat
python3 bench/analysis/local.py results/runs/k3s
```

- `python3 bench/run.py --list` でグループの一覧が出ます。
- 終わった実行はスキップするので、止まっても同じコマンドで続けられます。やり直すときは `results/runs/k3s/<グループ>/<実行>/` を消します。
- 公開済みの測定と同じ動きにするには、`kubectl -n sba-bench set env deploy/pu PUMP_MODE=async` を実行し、`QUORUM=off` を付けます。ただし重複防止などほかの修正は残るので、完全に同じにはなりません。
- 監視（Prometheus と Grafana）は `deploy/monitoring/enable.sh k3s` です。CPU を使うので、測定中は動かしません。
- 以前のバージョンを入れた k3s では、PostgreSQL のデータがそのまま使われます。作り直すなら先に `kubectl delete namespace sba-bench` を実行します（データは消えます）。

## 5. GKE で測る（GKE のレポート）

**費用がかかります**（前回は約 2 時間 50 分で 240 円の見積もり。[内訳](reports/gke/README.md#10-コスト)）。56 vCPU の割り当てが必要です。

```bash
deploy/gke/create_cluster.sh
nohup deploy/gke/safety_timer.sh $(( $(date +%s) + 4*3600 )) > timer.log &    # 4 時間後に必ずクラスタを消す
deploy/k8s/deploy.sh gke
deploy/monitoring/enable.sh gke             # CPU の記録に必要
python3 bench/run.py --target gke dedup smoke
deploy/gke/run_all.sh
python3 bench/analysis/gke.py results/runs/gke
gcloud container clusters delete sba-gke --zone asia-northeast1-b
```

最後に、クラスタとディスクが残っていないことを `gcloud container clusters list` と `gcloud compute disks list` で確かめてください。
