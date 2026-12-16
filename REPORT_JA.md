# スペースベースアーキテクチャ（SBA）の実機検証: チケット先着販売

作成: 2026-12-15（JST） / 実施環境: 共有 box（8 vCPU・約 15GiB、Debian 13、k3s 単一ノード）

## 0. 要約

人気ライブのチケット先着販売を題材に、**A: PostgreSQL の行ロック**と **B: SBA（Hazelcast を組み込んだ処理ユニット + 非同期のデータポンプ）**を同じ API で作り、5 つのシナリオを各 3 回ずつ測りました（Kotlin / Ktor、k6、k3s 上）。

> **注意（共有 box）:** k6・HAProxy・PostgreSQL・Redpanda・全 Pod が同じ 8 vCPU を奪い合っています。**絶対値ではなく A/B の比と伸び方**を見てください。公式の数値は「v4 再測定」（`results/v2/`）です。Grafana 付きの再実行（`results/showcase_mon/`）は監視のオーバーヘッドがあるため**スクリーンショット用で、公式値ではありません**。

| # | シナリオ | A（行ロック） | B（SBA） | 一言 |
|---|---|---|---|---|
| 1b | スケール（256 VU, 1→2→4 レプリカ） | 6.7k → 9.2k → 7.9k rps（4 台でむしろ頭打ち。ばらつき大） | 1.9k → 3.4k → 7.0k rps（ほぼ直線） | **1 台あたりは A が約 3.5 倍速い**。B は台数に比例して伸び、4 台でほぼ追いつく |
| 1a | 定常（固定 RPS, 2 レプリカ） | 4,000 rps でも p99 9.7 ms・エラー 0 | 3,000 rps まで持つが p99 は約 65 ms。4,000 では 3,764 rps で頭打ち（p50 55 ms, p99 0.84 s） | 同じ 2 台なら A のほうが余裕がある |
| 2 | 発売開始スパイク（0→4,000 rps） | 約 4〜5 秒で完売。p99 5.9 ms | 約 4〜7 秒で完売。p50 286 ms（飽和して待ち行列） | どちらも売り過ぎ 0・席数ぴったり |
| 3 | ホットキー（90% が 1 公演） | 2 台 2.7k → 4 台 1.8k rps（**台数を増やすと悪化**） | 2 台 3.6k → 4 台 6.9k rps | **B が 1.3 倍（2 台）〜3.9 倍（4 台）** |
| 4 | 1 台を kill -9（1,000 rps） | 復旧 4.9〜7.9 秒、エラー 17〜32 件、取りこぼし 0 | 復旧 10.8〜14.9 秒、エラー 29〜37 件、**応答済みなのに DB に無い 5〜7 席** | B は復旧が遅く、**わずかなデータ欠落**がある |
| 5 | PostgreSQL を 30 秒停止 | **販売ほぼ停止**（エラー 26%）。復帰後に **ghost 約 4.3 万席**がコミット | **販売継続**（エラー 0%）。DB の遅れは最大 36 秒、復帰後 4〜6 秒で追いつく | **SBA が最も効くのはここ** |

- **売り過ぎ（oversell）は A・B とも全 run で 0**。二重予約（重複 ID）も 0。DB・グリッドの最終状態で検証しました（`oversell` 列）。
- B の整合性のコスト: kill -9 で 5〜7 席の取りこぼし、グリッドだけ在庫が減って DB に記録が無い「在庫のリーク」（34〜341 席）、2 台同時のスケールダウンで公演の 38% がグリッドから消える（理由と対策は §6）。
## 1. 題材と設計の考え方

**題材: 人気ライブのチケット先着販売（フラッシュセール）。** 次の 3 つの性質が重なるので、スペースベースアーキテクチャ（SBA）の得意な点と弱い点を両方測れます。

1. 発売開始の瞬間にアクセスが 0 から一気に跳ね上がる（スパイク）。
2. 1 公演の「残席」という 1 つの値に書き込みが集中する（ホットキー）。
3. 売り過ぎ（oversell）は絶対に許されない。

同じ HTTP API を持つ 2 つのシステムを Kotlin（Ktor 3 + Netty）で作り、同じ k6 スクリプトで比べました。

```
POST /reservations  {"showId":1,"userId":42,"qty":2}  -> 201 | 409 sold_out | 404 | 503
GET  /shows/{id}                                       -> {"showId":1,"remaining":...}
```

| | A: 基準（従来型） | B: SBA |
|---|---|---|
| 構成 | ステートレスな API を N 台。毎回 PostgreSQL に問い合わせる | 処理ユニット（PU）N 台。PU = API + 組み込み Hazelcast メンバー |
| 残席の置き場所 | PostgreSQL の `shows.remaining` | Hazelcast の `IMap<showId, remaining>`（メモリ上） |
| 売り過ぎ防止 | `SELECT ... FOR UPDATE` で行ロック → `UPDATE` → `INSERT` を 1 トランザクションで実行 | 公演 ID でパーティション分割。持ち主（owner）のメンバー上で EntryProcessor が「足りていれば減らす」を原子的に実行。バックアップ 1 |
| DB への書き込み | 同期（応答前にコミット） | 非同期。PU がイベントをデータポンプ（Redpanda, Kafka API）に送り、データライターが PostgreSQL に冪等に書く |
| 起動時 | 不要 | データリーダーが DB から残席（容量 − 予約合計）を読み込んでグリッドに載せる |

### なぜこの設計か

- A は「DB の行ロック 1 本で正しさを守る」最も素直な作りで、SBA の効果を測る基準になります。
- B は SBA の 3 要素（処理ユニット / データポンプ / データライター・リーダー）をそのまま実装しました。残席の判定は **データの持ち主のスレッドで直列に**行われるので、分散ロックなしで売り過ぎを防げます（パーティションスレッドは 1 本ずつ処理）。
- 予約イベントは ID（UUID）付きで送り、ライターは `ON CONFLICT (id) DO NOTHING` で書き込みます。Kafka の at-least-once 配信で重複が来ても DB は二重にならない作りです。

## 2. アーキテクチャ

### 2.1 A: PostgreSQL 行ロック

```mermaid
flowchart LR
  K6["k6<br/>（クラスタ外・box 上）"] --> RT["HAProxy router"]
  subgraph NS["namespace sba-bench"]
    RT --> A1["api-a #1<br/>Ktor"]
    RT --> A2["api-a #2<br/>Ktor"]
    RT --> A3["api-a #N"]
    A1 & A2 & A3 -->|"BEGIN; SELECT … FOR UPDATE;<br/>UPDATE; INSERT; COMMIT"| PG[("PostgreSQL 17<br/>sba_a")]
  end
```

### 2.2 B: SBA（処理ユニット + データポンプ）

```mermaid
flowchart LR
  K6["k6<br/>（クラスタ外・box 上）"] --> RT["HAProxy router"]
  subgraph NS["namespace sba-bench"]
    RT --> P1["PU #1<br/>Ktor + Hazelcast"]
    RT --> P2["PU #2<br/>Ktor + Hazelcast"]
    RT --> P3["PU #N"]
    P1 <-. "パーティション複製<br/>(backup=1)" .-> P2
    P2 <-.-> P3
    P1 & P2 & P3 -->|"予約イベント<br/>(acks=all, 冪等)"| RP[["Redpanda<br/>topic: reservations (6 partitions)"]]
    RP --> WR["data writer<br/>Kotlin / Deployment"]
    WR -->|"バッチ INSERT<br/>ON CONFLICT DO NOTHING"| PG[("PostgreSQL 17<br/>sba_b")]
    PG -.->|"起動時に残席を読み込み<br/>(data reader)"| P1
  end
```

### 2.3 データポンプのシーケンス

```mermaid
sequenceDiagram
  participant C as クライアント (k6)
  participant PU as PU (API)
  participant HZ as Hazelcast owner (partition thread)
  participant BK as Hazelcast backup
  participant RP as Redpanda (data pump)
  participant W as data writer
  participant DB as PostgreSQL
  C->>PU: POST /reservations {showId, qty}
  PU->>HZ: submitToKey(showId, Reserve(qty))
  HZ->>HZ: 残席 >= qty なら減算（原子的）
  HZ->>BK: 同期バックアップ（backup-count=1）
  HZ-->>PU: 新しい残席 / -1(売切)
  PU-->>C: 201 (または 409) ← ここで応答。DB はまだ見ていない
  PU--)RP: send(イベント) 非同期・バッチ（linger 5ms）
  RP--)W: poll（最大 2,000 件）
  W->>DB: INSERT … ON CONFLICT (id) DO NOTHING（最大 1,000 行/文）
  DB-->>W: OK
  W->>RP: commitSync（DB 書き込み後にオフセット確定）
```

### 2.4 実際の構成（Kubernetes のリソース種別・言語・k6 の場所）

| 要素 | 実装 | k8s の種別 | 備考 |
|---|---|---|---|
| API（A） | Kotlin / Ktor 3.6.2 (Netty), HikariCP プール 16/Pod | **Deployment**（replicas 1/2/4） | イメージは `eclipse-temurin:21-jre`。ジャーは box の `app/build/install` を **hostPath** でマウント（イメージビルド不要） |
| PU（B） | 同じジャーを `ROLE=pu` で起動。Hazelcast 5.7.0 を組み込み | **Deployment**（replicas 1/2/4） + **headless Service** `pu-hz`（5701, メンバー探索）・`pu-web`（8080, ルーター用） | Hazelcast の Kubernetes 探索は `service-dns`（headless Service の DNS）。StatefulSet は使わず、永続データを持たない |
| データライター | **Kotlin**（同じジャーを `ROLE=writer` で起動）。kafka-clients のコンシューマ + JDBC バッチ INSERT | **Deployment**（replicas 1）+ NodePort Service（統計用 8081） | コンシューマグループ `writer`。手動 commit（DB 書き込み後） |
| データリーダー | PU 内のコード（起動時に DB から残席を `putIfAbsent`）。`/admin/reload` で再実行 | （PU の一部） | 別プロセスではない |
| データポンプ | Redpanda v26.3.2（Kafka API）単一ノード | **Deployment**（replicas 1, PVC なし）+ ClusterIP Service | トピック `reservations` は 6 パーティション |
| PostgreSQL | 17.12（公式イメージ） | **Deployment**（replicas 1, strategy Recreate）+ **PVC** `pg-data`（local-path）+ NodePort Service + ConfigMap（DB 作成 SQL） | StatefulSet ではなく Deployment。単一ノードの検証用 |
| ルーター | HAProxy 3.4.9 | **Deployment** + ConfigMap + NodePort Service | 下記の kube-proxy 制約の回避策 |
| **k6** | k6 v2.4.0 | **クラスタ外**。box のホスト上でプロセスとして実行（NodePort 経由で 172.30.0.2 に接続） | k6 自身も 0.3〜1.0 コアを使う（共有 box の注意点） |

namespace は `sba-bench` のみを使用し、K8s Research ボットの他のリソースには触れていません。

> **box 固有の制約と回避策:** この box の kube-proxy は、エンドポイントが 2 つ以上ある Service の iptables ルールを書けません（`iptables-restore` が失敗）。放置すると**クラスタ全体の Service 更新が止まる**ため、A・B の複数 Pod は headless Service の DNS を引く HAProxy で振り分けました（Service のエンドポイントは常に 1 つ）。このため負荷は「k6 → HAProxy → Pod」の経路を通り、HAProxy 自身も CPU を使います（A・B 共通の条件）。

## 3. 環境とバージョン

| 項目 | 内容 |
|---|---|
| ホスト | 共有 box: 8 vCPU / 約 15GiB、Debian 13、カーネル 6.12、systemd なし、cgroup v2 |
| Kubernetes | k3s v1.37.3+k3s1（単一ノード, flannel host-gw, servicelb なし）。namespace `sba-bench`（監視は `monitoring`） |
| 言語・FW | Kotlin 2.5.0 / Ktor 3.6.2 (Netty) / JDK 21.0.13（Temurin） / Gradle 9.9.4 |
| SBA 関連 | Hazelcast 5.7.0（組み込み, Kubernetes 探索 = headless Service の DNS）、kafka-clients 4.4.0、Redpanda v26.3.2（単一ノード） |
| DB | PostgreSQL 17.12（Pod: CPU 上限 2 / メモリ 2GiB, shared_buffers 256MB, synchronous_commit=on, max_connections 300）。HikariCP 7.1.0（A は 16 接続/Pod） |
| 負荷 | k6 v2.4.0（クラスタ外, box 上）。経路は k6 → HAProxy 3.4.9（Pod 振り分け）→ API / PU |
| 資源制限 | API・PU・writer: CPU 上限 1（writer は 1）、JVM `-Xmx512m`（writer 256m）、`-XX:ActiveProcessorCount=2`。Redpanda: CPU 1 / 1.5GiB（`--smp 1`） |
| ポンプ設定 | Producer: acks=all・冪等・linger 5ms。トピック 6 パーティション。writer はバッチ最大 1,000 行 + `ON CONFLICT DO NOTHING`、DB 書き込み後に手動 commit（at-least-once） |
| データ | 均等・スケール・定常: 100 公演 × 1,000 万席（売り切れない）。スパイク: 10 公演 × 3,000 席（完売まで測る）。予約は 1〜4 席 |
| 測定 | 各 run の前に JIT ウォームアップ（新しい Pod のみ 60 秒）→ DB とグリッドを初期化 → 本測定 30 秒（スパイク 20 秒、kill 60 秒、DB 停止 90 秒）。**各条件 3 回**、平均 ± 標準偏差 |
| システムパッケージ | **追加なし**（JDK・Gradle・k6・Python venv はすべて `/workspace/tools` に展開。apt は不使用） |

## 4. 結果

数値は 3 回の平均 ± 標準偏差です（全項目は `results/summary.md`）。**RPS は全応答/秒、goodput はエラーを除いた応答/秒**です。エラーのある行は goodput とエラー率を並べて読んでください（v4 の本測定ではシナリオ 1〜3 のエラー率はすべて 0%）。

### 4.1 シナリオ 1b: スケーリング（256 VU のクローズドループ, 30 秒）

| 構成 | goodput (rps) | p50 / p99 (ms) | エラー | app CPU（コア） | PG CPU | CPU ms/予約（全構成要素） |
|---|---|---|---|---|---|---|
| A ×1 | 6,688 ± 32 | 29.8 / 104.5 | 0% | 0.99 | 1.34 | 0.39 |
| A ×2 | 9,184 ± 1,486 | 20.2 / 103.5 | 0% | 1.82 | 1.97（上限 2） | 0.47 |
| A ×4 | 7,880 ± 2,030 | 22.7 / 157.1 | 0% | 2.27 | 1.99（上限 2） | 0.61 |
| B ×1 | 1,898 ± 51 | 204.0 / 328.1 | 0% | 1.01 | 0.07 | 0.69 |
| B ×2 | 3,423 ± 47 | 62.9 / 226.5 | 0% | 1.97 | 0.10 | 0.73 |
| B ×4 | 6,965 ± 114 | 23.9 / 196.6 | 0% | 3.96 | 0.17 | 0.70 |

- **A は PostgreSQL の CPU 上限（2 コア）に当たって頭打ち**になります。2 台で PG が 1.97 コア、4 台では PG が飽和し、box 全体の CPU も足りなくなってばらつきが大きくなります（RPS の変動係数 16〜26%）。
- **B は PU の CPU（1 コア/台）がボトルネック**で、台数に比例して伸びました（1→2→4 台で 1.8 倍、3.7 倍）。DB の CPU はほとんど使いません（0.07〜0.17 コア）。
- ただし B は 1 リクエストあたりの CPU が重い（0.7 ms 対 A の 0.4〜0.6 ms）。Hazelcast の操作の往復、シリアライズ、Kafka 送信が加わるためです。JFR のプロファイルでは CPU の 54% が Ktor/Netty のイベントループ、29% が Hazelcast のパーティションスレッド、9% が Kafka の送信スレッドでした。ポンプを止めても速度はほぼ変わらず（1 台の診断: ポンプあり 1,859 rps / なし 1,920 rps、差 3%）、**ポンプがボトルネックではありません**。
- このスケール検証は box が 8 vCPU なので 4 台が限界です（B ×4 で PU 4 コア + ポンプ 0.34 + k6 0.6〜0.9 + HAProxy）。それ以上の傾向は外挿です。

### 4.2 シナリオ 1a: 定常負荷（固定 RPS, 2 レプリカ, 30 秒）

| 目標 RPS | A: 達成 rps / p50 / p99 (ms) / エラー | B: 達成 rps / p50 / p99 (ms) / エラー | B の DB 遅れ p50 / p99 (ms) |
|---|---|---|---|
| 500 | 500 / 0.6 / 2.8 / 0% | 500 / 0.7 / 5.1 / 0% | 5 / 8 |
| 1,000 | 1,000 / 0.5 / 6.6 / 0% | 1,000 / 0.6 / 7.7 / 0% | 4 / 9 |
| 2,000 | 2,000 / 0.5 / 5.8 / 0% | 2,000 / 0.6 / 7.7 / 0% | 4 / 11 |
| 3,000 | 3,000 / 0.5 / 7.8 / 0% | 2,995 / 0.6 / 65 / 0% | 4 / 9 |
| 4,000 | 3,999 / 0.5 / 9.7 / 0% | **3,764** / 54.8 / 844 / 0%（飽和） | 5 / 36 |

- 3,000 rps 以下ではどちらも遅延は小さく、実用上の差はありません。B は 3,000 rps あたりから p99 が伸び始め、**2 台の飽和点は約 3,500 rps**です。
- B の **DB 書き込みの遅れ（定常）は p50 で約 4〜5 ms、p99 で 9〜36 ms**、最大でも 0.2 秒以内でした。

### 4.3 シナリオ 2: 発売開始スパイク（0 → 4,000 rps を 2 秒, 2 レプリカ）

10 公演 × 3,000 席（計 3 万席）。全員が完売まで購入します。

| | A | B |
|---|---|---|
| 平均 rps（全応答, 20 秒） | 3,816 ± 1 | 3,597 ± 255 |
| 完売までの時間 | 約 4〜5 秒 | 約 4〜7 秒 |
| p50 / p99 (ms) | 0.3 / 5.9 | 286 ± 408 / 626 ± 454 |
| エラー | 0% | 0% |
| 売り過ぎ・席数 | 0・全公演ぴったり完売 | 0・全公演ぴったり完売 |

- B は 2 台の処理能力（約 3.4k rps）を超える 4,000 rps が来るため、立ち上がりで待ち行列ができて p50 が数百 ms になります（3 回のうち 1 回は 7 秒かかり、ばらつきが大きい）。A は PostgreSQL がこの量を余裕で処理しました。**この box では A のほうがスパイクに強い**という結果です。
- 完売後は 409 が返るだけなので、どちらも軽くなります。

### 4.4 シナリオ 3: ホットキー（90% が 1 公演, 256 VU）

| 構成 | goodput (rps) | p50 / p99 (ms) | エラー |
|---|---|---|---|
| A ×2 | 2,726 ± 138 | 87.1 / 266 | 0% |
| A ×4 | 1,789 ± 92 | 101.1 / 594 | 0% |
| B ×2 | 3,595 ± 162 | 65.9 / 216 | 0% |
| B ×4 | 6,943 ± 177 | 27.6 / 159 | 0% |

- A は 1 つの行ロックに全員が並ぶため、**レプリカを増やすほど悪くなります**（2→4 台で −34%、待機する接続が増えるだけ）。均等アクセスの 9.2k rps から 2.7k rps へ落ちます。
- B は持ち主（owner）のパーティションスレッドが「減らす」だけを順番に処理するので、**均等アクセスの結果とほぼ同じ**（4 台: 6,965 → 6,943 rps）でした。ホットキーでは **1.3 倍（2 台）〜3.9 倍（4 台）**の差が付きます。1 つのキーの上限は 1 パーティションスレッドですが、今回の負荷（約 6k rps/キー）では飽和しませんでした。

### 4.5 シナリオ 4: 負荷中に 1 台を kill -9（1,000 rps, 60 秒, 20 秒時点）

| run | 復旧まで (s) | 障害後エラー数 | p99 (ms) | 応答済み qty | DB qty | lost | grid − DB | 売り過ぎ |
|---|---|---|---|---|---|---|---|---|
| A rep1 | 7.9 | 24 | 354 | 150,084 | 150,084 | 0 | — | 0 |
| A rep2 | 4.9 | 32 | 746 | 149,448 | 149,448 | 0 | — | 0 |
| A rep3 | 5.9 | 17 | 635 | 149,516 | 149,516 | 0 | — | 0 |
| B rep1 | 10.8 | 37 | 1,272 | 148,575 | 148,568 | **7** | +34 | 0 |
| B rep2 | 11.9 | 29 | 1,128 | 148,454 | 148,448 | **6** | +322 | 0 |
| B rep3 | 14.9 | 37 | 1,096 | 148,567 | 148,562 | **5** | +341 | 0 |

復旧 = 障害後に「エラーが出る、または目標の 90% 未満」の秒が最後に終わるまで。

- **A**: 止まった API の処理中のトランザクションは PostgreSQL がロールバックするので、**取りこぼしも二重もなし**。復旧は約 5〜8 秒。
- **B**: 生き残った PU がバックアップから引き継ぐので販売は続きます。ただし、再起動した JVM は JIT が冷えているため、約 10〜15 秒は p99 が 1 秒前後に悪化します（図 `ts_kill.png`）。
- **B のデータ欠落（重要）**: kill された PU の Kafka プロデューサのバッファにあった予約イベントが失われ、**クライアントには 201 を返したのに DB に無い予約が 5〜7 席分**ありました（`lost`）。さらに、グリッドの在庫は減ったのに応答が失敗して DB に記録が無い分が 34〜341 席あります（`grid − DB`、在庫のリーク）。いずれも「売り過ぎ」ではなく「売り損じ・取りこぼし」の側ですが、非同期のデータポンプを使う SBA に固有のコストです。

### 4.6 シナリオ 5: PostgreSQL を停止（1,000 rps, 90 秒, 20 秒で停止 → 50 秒で再開）

| | A | B |
|---|---|---|
| 停止中の成功/秒 | **0** | **1,000**（ほぼ変化なし） |
| 停止中のエラー/秒 | 約 520（5 秒でタイムアウト） | 0 |
| 全体のエラー率 | 25.7〜26.2% | 0% |
| p99 (ms) | 5,001（k6 のタイムアウト上限） | 6〜44 |
| 復旧まで（停止から） | 約 38.9 秒（DB 復帰の約 8 秒後） | 復旧という概念なし |
| DB の遅れ（最大） | — | 35.7 秒（停止期間 + 書き込み） |
| 復帰後に DB が追いつくまで | — | 4.3〜5.7 秒（キューの滞留は最大 約 3.6 万件） |
| 取りこぼし（lost） | 0 | 0 |
| ghost（DB にあるが 201 を見ていない） | **42,260〜43,135 席** | 0 |
| 重複・売り過ぎ | 0・0 | 0・0 |

**A の「lost = −42,959」はバグではなく実際の現象でした。** k6 のタイムアウト（5 秒）で「失敗」と判定されたリクエストが、サーバー側では HikariCP / コルーチンのキューで待ち続け、DB の復帰後に**コミットされてしまった**ためです（`lost = クライアントが 201 を見た席数 − DB の席数` が負になる）。復帰直後の 55〜58 秒に、1 秒あたり 4,000〜6,700 件が一気にコミットされています（図 `ts_dbstop_A_ghost.png`）。利用者から見ると「エラーだったのに席が取られている」状態（ghost）で、**実運用では API 側のタイムアウト・キュー上限・冪等キーが必要**です。評価指標は `lost`（応答済みなのに DB に無い）と `ghost`（DB にあるのに応答を見ていない）に分けました。

**B は DB が止まっても売り続けます。** イベントは Redpanda に溜まり（図 `ts_dbstop.png` の下段）、DB が戻ると約 5 秒で追いつきました。ただしその間は、PU と Redpanda が同時に落ちると未反映分を失うリスクがあります（Redpanda は単一ノード・PVC なし）。

## 5. 図

すべて `/workspace/sba-ticket/charts/`（全体）と `/workspace/sba-ticket/results/charts/slides/`（発表用 16:9）にあります。

| ファイル | 内容 |
|---|---|
| `charts/latency_vs_rps.png` | 固定 RPS に対する p50・p99・達成スループット |
| `charts/throughput_scaling.png` | 1/2/4 レプリカのスケーリング（均等・ホットキー） |
| `charts/db_lag_timeline.png` | B の DB 書き込み遅れ（定常と DB 停止） |
| `charts/failure_timeline_kill.png`, `failure_timeline_dbstop.png`, `spike_timeline.png` | 障害・スパイクの時系列 |
| `charts/cpu_breakdown.png` | 構成要素ごとの CPU |
| `results/charts/slides/ts_spike.png`, `ts_kill.png`, `ts_dbstop.png`, `ts_dbstop_A_ghost.png` | 発表用の時系列（A と B を重ねて表示） |
| `results/charts/slides/res_*.png` | Pod ごとの CPU・メモリの時間変化 |
| `results/charts/slides/term/*.png` | ターミナル風スクリーンショット（k6 の結果、kubectl get pods、Redpanda のラグなど） |
| `results/charts/slides/grafana/*.png` | Grafana ダッシュボード「SBA チケット販売」のスクリーンショット（監視あり・参考値） |

## 6. 考察: SBA が勝つ点・負ける点と整合性のトレードオフ

### 6.1 SBA（B）が勝った点

1. **DB 障害への耐性**（シナリオ 5）: DB が 30 秒止まっても販売を続け、エラー 0%・p99 数十 ms。復帰後 5 秒で DB が追いつきました。A は販売が止まり、復帰後には「エラーだったのに席が取られた」ghost が約 4.3 万席分発生しました。
2. **ホットキーに強い**（シナリオ 3）: 在庫判定が持ち主のスレッドで直列に行われるため、ロック待ちの行列ができません。4 台で A の 3.9 倍。
3. **水平スケール**（シナリオ 1b）: DB を使わないので台数にほぼ比例して伸びます。A は PostgreSQL の CPU（2 コア）で頭打ちで、台数を増やしてもほとんど伸びません。
4. **DB の負荷が小さい**: PG の CPU は A の 1.3〜2.0 コアに対して B は 0.07〜0.17 コア。書き込みはまとめて（最大 1,000 行/文）行えます。

### 6.2 SBA（B）が負けた点

1. **1 台あたりの効率**: 1 リクエストあたりの CPU が A の約 1.2〜1.8 倍。同じ 1〜2 台なら A のほうが速く、スパイクでも A の p99 が小さい（シナリオ 1・2）。SBA の利点は「台数を増やしたとき・ホットキー・DB 障害」に出ます。
2. **PU 障害時の復旧が遅く、データを少し失う**（シナリオ 4）: 復旧 10〜15 秒（A は 5〜8 秒）、応答済みなのに DB に無い予約が 5〜7 席、在庫のリーク 34〜341 席。
3. **運用の複雑さ**: グリッド・ポンプ・ライター・リーダーの 4 要素を運用する必要があり、DB だけの A に比べて壊れる場所が多い。

### 6.3 整合性のトレードオフ（B）

| 項目 | 状況 |
|---|---|
| 売り過ぎ | **0**（EntryProcessor はパーティションスレッドで直列実行）。全 run で DB とグリッドを照合して確認 |
| 二重予約 | 0。イベントは UUID 付き、ライターは `ON CONFLICT DO NOTHING`。at-least-once の重複は DB で除去（今回の run では重複は発生せず） |
| DB との整合 | **結果整合**（定常で p99 9〜36 ms、DB 停止中は最大 36 秒の遅れ）。DB だけを見る別システムは古い値を読む |
| PU 異常終了 | プロデューサのバッファ内イベントを失い得る（取りこぼし 5〜7 席）。対策: 送信完了を待ってから 201 を返す（レイテンシ増）、または Outbox / グリッドの MapStore（write-through）を使う |
| 在庫のリーク | グリッドは減ったが応答が失敗 → DB に記録なし（34〜341 席）。対策: 予約を 2 段階（仮押さえ → 確定）にして、仮押さえに TTL を付ける |
| **バックアップ数** | `stock` マップは **backup-count = 1 だけ**。**同時に 2 メンバーを失うとデータが消えます**（実測: 4 台 → 2 台へ同時にスケールダウンすると、100 公演のうち 38 公演がグリッドから消え、その公演への予約は 503 になった。`/admin/reload` で DB から復元して解消。図 `term/scaledown_data_loss.png`）。**スプリットブレイン保護も CP Subsystem も使っていません**。ネットワーク分断時に両側が同じ席を売る可能性があり（AP 型）、マージ後に売り過ぎが起こり得ます。今回は分断のテストをしていません |
| コードの不具合（実測で見つけた） | データが無い公演への予約で EntryProcessor が NullPointerException（`Pu.kt:36`。Kotlin が非 null と見なして null チェックを省いた）→ 404 ではなく 503 を返す。`entry.value` を `Long?` として扱えば直る |

### 6.4 A 側の落とし穴

- DB が止まると、**クライアントのタイムアウト後も処理待ちのリクエストが残り**、復帰後にコミットされる（ghost）。API にはタイムアウトとキューの上限、冪等キーが必要です。
- ホットキーでは行ロックの待ち行列が伸びるだけで、レプリカを増やすと**悪化**します。

## 7. 調査メモ

### 7.1 A-r1 の rep3 で 22% エラーが出た原因（HAProxy の誤判定）

最初の掃引（v1）で A ×1 の rep3 が 4,103 rps・エラー 21.7%、B ×1 の rep1 が 50% エラーでした。原因は **HAProxy のヘルスチェック**です。

- ルーターのログに `Server be_a/a1 is DOWN, reason: Layer7 timeout, check duration: 501ms. 0 active ... 256 sessions active` があり、時刻はエラーが出た run と一致（16:27:19 など。`results/diag/router-503/haproxy.log`）。
- 設定が `fall 1` + 既定のチェックタイムアウト 500 ms だったため、飽和した 1 台の `/health` が 1 回遅れただけで唯一のサーバーが DOWN と判定され、HAProxy が **503 を返していた**（`be_a` バックエンドの 5xx 累計 約 10.4 万件）。アプリのタイムアウトでも接続プールの枯渇でもありません。
- 修正: `fall 2` と `timeout check 2s`（`k8s/45-router.yaml`）。再測定（v2/v4）では **A ×1・B ×1 のエラーは 6 run とも 0%**。
- **公平性の扱い**: 集計表は RPS（全応答）と goodput（エラーを除く）とエラー率を並べて出し、エラー率 1% 超の行には ⚠ を付けます。エラーのある run の RPS を、エラー 0 の run と同じ土俵で比較しません（v4 の本測定では、スケール・定常・スパイク・ホットキーのエラー率は全行 0%）。

### 7.2 box の速度が途中で約 2 倍に変わった

最初の掃引（v1, 16:17〜17:28）は、同じ構成の再測定（v2, 17:30〜19:10）より**どの構成も約半分の速度**でした（A ×1: 3.2k → 6.7k rps、B ×1: 0.95k → 1.9k rps）。共有 box の他の負荷が原因と考えられますが、特定はできていません。**A/B 比（約 3.5 倍）は同じ**でした。そのため、公式値は全シナリオを同じ条件で取り直した v2 に統一し、v1 は `results/v1/` に参考として残しています。絶対値が簡単に 2 倍変わるので、**この報告は比と傾向だけを根拠にしてください**。

### 7.3 ウォームアップ

最初の試行（calib）は ウォームアップ 8 秒で測ったため、JIT が冷えた B が遅く出ました。そこで、**新しい Pod が出たときだけ 60 秒（192 VU）のウォームアップ**を入れる運用にしました。kill 後に再起動した Pod が冷えている影響（シナリオ 4 の p99 悪化）は、実際の障害時の挙動として測定に含めています。

## 8. 監視スタックと Grafana（参考）

- namespace `monitoring` に Prometheus・Grafana・postgres_exporter を軽量マニフェストで構築（`monitoring/`）。スクレイプ対象: cAdvisor（Pod の CPU・メモリ）、PostgreSQL、Redpanda `/public_metrics`（コンシューマラグ）、HAProxy 組み込みエクスポータ、JVM と Hazelcast の JMX（jmx_prometheus_javaagent）。k6 は remote write で Prometheus に送ります。
- ダッシュボード「SBA チケット販売」: req/s、p50/p99、エラー率、Pod CPU・メモリ、writer の滞留（Redpanda の max_offset − committed_offset。組み込みの consumer_group_lag_sum は 0 のままだったため差分で算出）、PostgreSQL の TPS と実行中クエリ数、HAProxy の応答コード。
- **監視を有効にした再実行（スパイク・DB 停止・PU kill の A/B 各 1 回）は、JMX エージェント・スクレイプ・cAdvisor のオーバーヘッドがあるためスクリーンショット専用で、公式の数値ではありません。公式の数値は監視なしで取った v4（`results/v2/`）です。**
- Grafana の管理者パスワードはランダム生成して `/workspace/sba-ticket/monitoring/.grafana-admin-password`（権限 600）にだけ保存しています。スクリーンショット用に匿名の閲覧者（Viewer）権限を有効にしています。
- アクセス: `kubectl -n monitoring port-forward --address 0.0.0.0 svc/grafana 3000:3000`（KUBECONFIG は `source /workspace/k8s-research/scripts/env.sh`）。NodePort でも `http://172.30.0.2:30300`（Prometheus は `:30090`）。

## 9. 制約と限界

- 単一の共有ノード（8 vCPU）。k6・HAProxy・全 Pod が同じ CPU を使うため、絶対値は参考にならず、4 台以上のスケールは測れていません。ネットワークも同一ホスト内で、実際のクラスタ間通信（Hazelcast の複製）の遅延は含みません。
- 各測定は 20〜90 秒。長時間のドリフト（GC、WAL のチェックポイント、メモリ増加）は見ていません。
- A・B とも**チューニングしていません**（A の接続プール 16、B の Hazelcast のスレッド数、Kafka の linger など）。PostgreSQL は `synchronous_commit=on` で、コンテナ内の 2 コア上限です。
- Redpanda は単一ノード・永続化なし。B の「DB 停止に強い」は、ポンプが生きている前提です。
- スプリットブレイン・ネットワーク分断、複数 PU の同時障害時の振る舞いは未検証（上記のとおり設計上は弱い）。
- 失敗系は 1 条件につき 3 回。ばらつきは表の ± を参照。

## 10. 次のステップ

1. **Hazelcast 側の強化**: backup-count 2、graceful shutdown（`hazelcast.shutdownhook.policy=GRACEFUL`）、スプリットブレイン保護の確認、CP Subsystem での在庫判定との比較。
2. **取りこぼしの解消**: 201 を返す前にプロデューサの送信完了を待つ構成や Outbox（グリッドの MapStore）にして、遅延とのトレードオフを測る。
3. **複数ノード**での再測定（Hazelcast の複製の遅延、ホットキーの上限）。
4. **Go + Olric 版**を同じシナリオで比較（「定番の実装」と「軽量実装」の差）。
5. A の改善版（タイムアウトとキュー上限、`SKIP LOCKED`、在庫の小分け）と B を比べて、「A をうまく作ったらどうか」を公平に見る。
6. 結果を Zenn の記事にする場合は、公開前に確認が必要です（このリポジトリからは何も公開していません）。
