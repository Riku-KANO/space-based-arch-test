# 構成

同じ HTTP API を 2 通りに作って比べます。1 つのジャーを環境変数 `ROLE` で役割分けします（[Main.kt](../app/src/main/kotlin/sba/Main.kt)）。

| | A: 行ロック（基準） | B: スペースベースアーキテクチャ（SBA） |
|---|---|---|
| 残席の置き場所 | PostgreSQL の `shows.remaining` | 処理ユニット（PU）が分担して持つメモリ（Hazelcast の IMap `stock`） |
| 売り過ぎを防ぐ方法 | `SELECT ... FOR UPDATE` で公演の行をロック | 公演ごとに決まった持ち主が、1 件ずつ順番に減らす |
| DB への書き込み | 応答の前にコミット | 予約イベントを Kafka（Redpanda）に送り、ライターがあとからまとめて書く |
| 役割（`ROLE`） | `baseline` | `pu`、`writer` |

```mermaid
flowchart LR
  C[クライアント / k6] --> R[HAProxy]
  R -->|:8081| A[api-a ×N]
  A -->|行ロック| PG[(PostgreSQL)]
  R -->|:8080| P[PU ×N<br/>API + Hazelcast]
  P <-->|複製| P
  P -->|予約イベント| K[[Redpanda]]
  K --> W[writer] -->|まとめて INSERT| PG
  PG -.->|起動時・データを失ったときに残席を読む| P
```

## B の予約 1 件の流れ

```mermaid
sequenceDiagram
  participant C as クライアント
  participant P as PU（受けた）
  participant O as PU（公演の持ち主）
  participant B as PU（複製）
  participant K as Redpanda
  participant W as writer
  participant D as PostgreSQL
  C->>P: POST /reservations {requestId, showId, qty}
  P->>O: Reserve
  O->>O: 同じ requestId がある？ → 前と同じ結果<br/>なければ残席を減らし、requestId を覚える
  O->>B: 同じ処理を複製側でも実行
  O-->>P: 結果
  P->>K: 予約イベント（同じ requestId の再送でも必ず送る）
  K-->>P: 保存した（ack）
  P-->>C: 201
  K->>W: まとめて読む
  W->>D: INSERT ... ON CONFLICT (id) DO NOTHING
  W->>K: 読み終えた位置を確定
```

守っている約束と、その場所です。

| 約束 | 守り方 | コード |
|---|---|---|
| 売り過ぎない | 持ち主のスレッドで 1 件ずつ処理。分断時は過半数に届かない側が売るのをやめる | [StockProcessors.kt](../app/src/main/kotlin/sba/grid/StockProcessors.kt)、[HazelcastConfig.kt](../app/src/main/kotlin/sba/grid/HazelcastConfig.kt) |
| 再送しても 1 件だけ売れる | 残席と一緒に最近の `requestId` を覚え、DB でも主キーで重複を捨てる | [Stock.kt](../app/src/main/kotlin/sba/grid/Stock.kt)、[ReservationStore.kt](../app/src/main/kotlin/sba/writer/ReservationStore.kt) |
| 201 を返した予約は DB に残る | Kafka の保存確認を待ってから 201。確認できなければ 503 を返し、再送でもう一度送る | [GridReservationService.kt](../app/src/main/kotlin/sba/pu/GridReservationService.kt)、[EventPump.kt](../app/src/main/kotlin/sba/pu/EventPump.kt) |
| 古い残席を読み込まない | ライターが追いつくまで読み込まない。追いつかなければ売らずに待つ | [StockLoader.kt](../app/src/main/kotlin/sba/pu/StockLoader.kt) |
| 断った注文をあとから売らない（A） | 注文ごとに期限を持ち、過ぎたらコミットしない | [RowLockReservationService.kt](../app/src/main/kotlin/sba/baseline/RowLockReservationService.kt) |

守れていないことは [既知の問題と対応](known-issues.md#残っている制約) にあります。

## HTTP API（A と B で共通）

```
POST /reservations  {"requestId":"<UUID、省略可>", "showId":1, "userId":42, "qty":2}
GET  /shows/{id}
GET  /health
```

| 応答 | 意味 | 同じ `requestId` で再送してよいか |
|---|---|---|
| 201 `{"reservationId", "remaining"}` | 予約できた。再送への答えには `"replay":true` が付く | — |
| 409 `sold_out` | 残席が足りない | 結果は変わらない |
| 404 `not_found` | 公演がない | 結果は変わらない |
| 400 `bad_request` | リクエストの形が違う | 結果は変わらない |
| 422 `request_id_reused` | その `requestId` は別の内容の注文で使われた | 新しい `requestId` を使う |
| 503 `unavailable` | いまは処理できない | **再送する** |
| 503 `no_quorum` | 分断中で、この PU は少数側にいる（B） | **再送する**（別の PU に届けば売れる） |
| 503 `indeterminate` | 売れたかどうか確かめられなかった（B） | **必ず再送する**。再送しないと席だけ減ったままになることがある |

`requestId` を省略すると再送を見分けられません。B の PU には運用用の `GET /admin/grid`、`GET /admin/stats`、`POST /admin/reload`、`POST /admin/resetstats` もあります。認証がないため、ルーターは `/admin` を通しません。

## ソースの読み方

[app/src/main/kotlin/sba/](../app/src/main/kotlin/sba/) の下です。

| パッケージ | 内容 |
|---|---|
| `reservation` | A と B で共通の API、注文、結果、予約イベント |
| `baseline` | A の本体 |
| `grid` | B の残席データと、それを減らす処理、Hazelcast の設定 |
| `pu` | B の処理ユニット: 予約の流れ、Kafka への送信、残席の読み込み、管理用 API |
| `writer` | B のライター |
| `common` | 環境変数、JSON、DB 接続 |

`ROLE=pu` なら [ProcessingUnit.kt](../app/src/main/kotlin/sba/pu/ProcessingUnit.kt) から読むと、部品のつながりがわかります。
