# sba-ticket: チケットの先着販売を、行ロックとスペースベースアーキテクチャで比べる

人気ライブのチケットのように、一瞬にアクセスが集中し、1 つの公演に注文が偏り、それでも売り過ぎてはいけない。そういう販売を 2 通りの方法で作り、速さと、障害が起きたときの正しさを測りました。

- **A: 行ロック** — どのサーバーも状態を持たず、注文のたびに PostgreSQL の行をロックする。よくある作り方です。
- **B: スペースベースアーキテクチャ（SBA）** — 残席をサーバー群のメモリ（Hazelcast）に分けて持ち、DB にはあとから書く。

Kotlin（Ktor）で書き、Kubernetes 上で k6 から負荷をかけています。

## 結果

![台数を増やしたときの処理数](docs/reports/gke/charts/gke_throughput_scaling.png)

| 比べたこと | A: 行ロック | B: SBA |
|---|---|---|
| 1〜2 台での速さ（1 台のホスト） | **速い**（1 台で毎秒 6,700 件） | 1 台で毎秒 1,900 件 |
| 台数を増やす（GKE、2 → 16 台） | 毎秒 5,300 → 3,000 件に**下がる** | 毎秒 2,900 → 14,100 件に伸びる |
| 1 公演に 90% が集中（1 台のホスト、4 台構成） | 毎秒 1,800 件 | **毎秒 6,900 件** |
| DB が 30 秒止まる | 販売が止まる | **売り続ける** |
| サーバーが 1 台落ちる | 注文を失わない | 確定した注文を 5〜7 席分失った |
| ネットワークが分断される（GKE） | 測っていない | 15,000 席に対して最大 9,506 席**売り越した** |

B は規模と DB の障害に強く、その代わり、正しさを保つ仕組みを自分で作り込む必要があります。A は小さい規模なら速く、単純です。

> **この表は修正前のコードの結果です。** 最後の 2 行のような問題は、その後のコードで直し、Docker 上で同じ種類の障害を起こして確かめました。**修正後の速さは測り直していません**。詳しくは [既知の問題と対応](docs/known-issues.md) にあります。

## 動かしてみる

Docker と Python 3.9 以上があれば動きます。

```bash
make up       # A が localhost:28080、B が localhost:28081 で動く（初回のビルドは数分）
make verify   # 重複注文・売り切れ・サーバーの強制終了で、注文と席が 1 件も狂わないことを確かめる
make down     # 片付け
```

## 読む順番

1. [構成](docs/architecture.md) — 2 つの方式の仕組み、注文 1 件の流れ、API
2. [ローカルのレポート](docs/reports/local/README.md) — 1 台のホストで 5 つのシナリオを測った結果
3. [GKE のレポート](docs/reports/gke/README.md) と [障害テスト](docs/reports/gke/faults.md) — 16 台まで増やした結果、ノード障害とネットワーク分断
4. [既知の問題と対応](docs/known-issues.md) — 見つかった問題、直し方、残っている制約
5. [再現手順](docs/reproduce.md) — 手元の Docker から GKE まで

## ディレクトリ

| パス | 内容 |
|---|---|
| [app/](app/) | アプリ（Kotlin）。1 つのジャーが、環境変数で A・B・ライターになる |
| [compose.yaml](compose.yaml) | 手元で動かす構成 |
| [e2e/](e2e/) | 障害を起こして、注文と席の数を突き合わせる検査 |
| [deploy/k8s/](deploy/k8s/) | Kubernetes のマニフェスト。共通の `base` と、k3s・GKE・kind ごとの差分 |
| [deploy/monitoring/](deploy/monitoring/)、[deploy/gke/](deploy/gke/) | Prometheus と Grafana、GKE のクラスタ作成 |
| [bench/](bench/) | 負荷試験（`run.py`）、集計（`analysis/`）、調査用の道具（`tools/`） |
| [results/](results/) | 公開した測定の生データ |
| [docs/](docs/) | 説明とレポート。設定の一覧は [configuration.md](docs/configuration.md) |
| [archive/](archive/) | 古い版と作業記録。いまは使わない |

## テスト

```bash
make test        # アプリの単体テスト、測定スクリプトのテスト、マニフェストの展開
make verify-all  # 起動した環境への検査をすべて（2 分ほど）
```

`make test` には JDK 21（なければ Gradle が取得）、kubectl、`pip install -r bench/requirements.txt` が必要です。測定スクリプトのテストは、生データから計算した数字が公開した表と一致することも確かめます。
