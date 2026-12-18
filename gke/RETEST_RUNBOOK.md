# GKE 再試験の実行手順

計画は Claude Doc「SBA再試験の計画(GKE)」、直した点は `RETEST_FIXES.md`。合格基準は p99 ≤ 100ms かつ 失敗+未送信 ≤ 0.1%、規模は標準案（2026-12-17 に加納さんが決定）。

すべて `gke/scripts/retest.sh` の段階ごとのコマンドで進む。どの段階も途中で止まったらもう一度同じコマンドを打てばよい（結果がある試験は飛ばす）。

```mermaid
flowchart LR
  L[0. 手元で確認<br/>k3s・費用0円] --> C[1. 準備の確認<br/>check]
  C --> B[2. ビルド<br/>build]
  B --> K[3. クラスタ作成<br/>create・自動削除タイマー6.5時間]
  K --> D[4. 配備<br/>deploy]
  D --> R[5. 試験<br/>run 約4.5時間]
  R --> S{Spot の中断?}
  S -- あり --> RR[rerun-spot]
  RR --> S
  S -- なし --> Y[6. 集計<br/>summary]
  Y --> X[7. 削除<br/>delete・ディスクも確認]
```

## どこで流すか

- 5時間ほど流し続けるので、スリープしない PC で `tmux` か `nohup` の中で動かす。共有PC（前回流した場所、ツールと k3s がそろっている）が向いている。
- 必要なもの: `gcloud`（`gke-gcloud-auth-plugin` 入り）、`kubectl`、`python3`、JDK 21、Gradle 9 系。
- gcloud は、プロジェクト `space-based-arch-test` でクラスタを作れるアカウントでログインしておく。共有PCの他の人のファイルやプロセスには触らない。
- gcloud が `/home/box/google-cloud-sdk/bin` 以外にある PC では `export GCLOUD_BIN=$(dirname $(which gcloud))`。

## 0. 手元で確認（費用0円、GKE の前に1回）

`RETEST_FIXES.md` の「ローカル（共有PCの k3s）で試す」の 1〜4。`dedup` と `verify` の `oversell_qty`・`grid_vs_db_qty` が 0 であることを見てから GKE に進む。

## 1〜7. GKE

```bash
git fetch && git checkout retest-run
cd gke/scripts
./retest.sh check      # アカウント、CPU の割り当て（56 vCPU 要る、前回 64 に引き上げ済み）、残っているクラスタ
./retest.sh build      # gradle test installDist（GRADLE=/path/to/gradle で指定可）
./retest.sh create     # 自動削除タイマーを先に起動してからクラスタを作る（約10分）
./retest.sh deploy     # PG・Redpanda（PVC）、writer、router、k6、Prometheus/Grafana
tmux new -s retest './retest.sh run'    # 試験一式（約4.5時間）。ログは gke/results_retest/run.log
./retest.sh cost       # いつでも: クラスタの経過時間から見込み額
./retest.sh rerun-spot # run.log に WARNING（Spot の中断の疑い）が出た試験だけやり直す
./retest.sh summary    # gke/results_retest/summary.md
./retest.sh delete     # 名前空間（PVC のディスク）→ クラスタの順に消し、残りを表示
```

`delete` の最後に出る「pvc disks left」が空であることを必ず見る。クラスタだけ消すと PVC のディスク（20GiB×2）が残って課金が続く。自動削除タイマーも同じ順で消す。

## 試験の中身（run）

| 段階 | 内容 | 回数 | 目安（分） |
|---|---|---|---|
| 疎通 | smoke（A・B 2台、15秒） | 2 | 3 |
| 4 | A の接続プール合計 8・16・32（4台、段階負荷）。最良の値を以後の A に使う | 3 | 17 |
| 5 | 処理量: A 2・4・8台、B 2・4・8・16台、各3回 | 21 | 116 |
| 5 | 人気公演90%: A 4台、B 4台・16台、各2回 | 6 | 33 |
| 6 | 売り切れ（100公演×1,500席、毎秒1,000件を120秒）A・B 4台 | 4 | 14 |
| 7 | ノードのクラッシュ（売り切れ試験の30秒後）A・B | 6 | 30 |
| 7 | PostgreSQL の kill -9（同上）A・B | 4 | 20 |
| 7 | 旧設定（心拍5秒・60秒で死亡判定）で B のクラッシュ | 1 | 5 |
| 7 | 分断 1対3 と 2対2（B、10公演×1,500席、60秒） | 4 | 22 |

段階負荷は1段40秒×6段で、前回の中央値の 0.6〜1.5倍（`retest.sh` の `BASE_*`）。全段が合格したときは「最大処理量は1.5倍の段以上」と読む。

作成・配備（約25分）と削除（約10分）を足して約295分、予備15%込みで約5.75時間。

## 費用の見込み

| 案 | 時間 | 見込み | 安全係数1.5倍 |
|---|---|---|---|
| 標準 | 5.75時間 | 約1,150円 | 約1,730円 |
| 自動削除タイマーまで | 6.5時間 | 約1,300円 | 約1,950円 |

単価 $1.237/時。全部 Spot なら $0.582/時（ノード・ブートディスク・管理料 $0.576 + PVC 2×20GiB）で、負荷ノード4台をオンデマンドにした分（1台 $0.193 − Spot $0.0292）を足した。東京のオンデマンド単価は公式の料金表から読めず、アイオワの $0.1499 からの見積もり。1ドル=161.87円。12月の上限は5,000円（加納さん、2026-12-18）。計算上の見込みで、請求額は課金画面で確かめる。

負荷ノード（k6・HAProxy）はオンデマンド、data と pu は Spot のまま。2026-12-17 の実行で、Spot の負荷ノード4台中2台が中断され、asia-northeast1-b の在庫切れで作り直せなかったため。Spot に戻すときは `LOAD_SPOT=1 ./retest.sh create`、そのときは `USD_PER_H=0.582` も付ける。

## 計画との違い

- 旧コードで重複の経路を再現する1回は入れていない（旧コードに計数を足す必要がある）。計画の「削り方」にある項目で、約10分減る。
- k6 の上限 VU はインスタンスあたり 1,500（`K6_MAX_VUS`）。2026-12-17 に 3,000 で k6 がメモリ上限 5GiB を超えて落ちたため。足りなければ未送信として数える。
- A の人気公演の段階は、前回 4台の結果がないので毎秒1,000件を基準にした。

## 結果の渡し方

`tar czf results_retest.tgz -C gke results_retest` をチャットに添付する。Grafana のパスワードはこの中に入らない（`gke/.grafana-admin-password` は別の場所）。
