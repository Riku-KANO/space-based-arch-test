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
