# 設定

設定はすべて環境変数です。

## アプリ

| 変数 | 既定 | 使う役割 | 意味 |
|---|---|---|---|
| `ROLE` | （必須） | 全部 | `baseline`（A）、`pu`（B の処理ユニット）、`writer`（B のライター） |
| `PORT` | 8080、writer は 8081 | 全部 | HTTP のポート |
| `DB_URL` | （必須） | 全部 | `jdbc:postgresql://...`。A は `sba_a`、B は `sba_b` |
| `DB_USER`、`DB_PASSWORD` | `bench` | 全部 | クラスタ内だけで使う検証用の値 |
| `DB_POOL` | A は 16、PU は 2 | baseline, pu | DB 接続数 |
| `REQUEST_TIMEOUT_MS` | 4000 | baseline | 注文の期限。過ぎた注文はコミットしない。クライアントの待ち時間（k6 は 5 秒）より短くする |
| `KAFKA_BOOTSTRAP` | （必須） | pu, writer | Kafka の接続先 |
| `PUMP_MODE` | `sync` | pu | `sync`: Kafka の保存確認を待って 201 を返す。`async`: 待たない（**公開済みの測定はこの動き**）。`off`: 送らない（原因調査用） |
| `PUMP_ACK_TIMEOUT_MS` | 3000 | pu | 保存確認を待つ上限。過ぎたら 503 `indeterminate` |
| `HZ_MIN_CLUSTER` | 0（保護なし。起動時に警告） | pu | 売り続けるのに必要な PU の数。**過半数（台数 ÷ 2 + 1）にする**。2 台以下では保護できない |
| `HZ_BACKUP_COUNT` | 1 | pu | 残席の複製の数。同時に失ってよい PU の数 |
| `HZ_SERVICE_DNS` | なし | pu | 全 PU の IP を返す DNS 名 |
| `HZ_MEMBERS` | `127.0.0.1` | pu | `HZ_SERVICE_DNS` を使わないときの PU の一覧（カンマ区切り） |
| `HZ_INTERFACE` | なし | pu | ネットワークが複数あるとき、Hazelcast が使うアドレス（例 `10.0.1.*`） |
| `HZ_PROPS` | なし | pu | Hazelcast のプロパティの上書き（`名前=値,名前=値`） |
| `DEDUP_WINDOW_S`、`DEDUP_MAX` | 30、10000 | pu | 再送を見分けるために `requestId` を覚えておく秒数と、公演ごとの最大数。全 PU で同じ値にする |
| `LOAD_WAIT_LAG_S` | 60 | pu | 残席を読む前に、ライターが追いつくのを待つ上限。過ぎたらやり直す |
| `SHUTDOWN_DRAIN_MS` | 2000 | pu | 停止時、ルーターが振り分けをやめるまで待つ時間 |

PU の台数を変えるときは `HZ_MIN_CLUSTER` も変えてください。`bench/run.py` は台数に合わせて自動で変えます。

## Docker Compose

| 変数 | 既定 | 意味 |
|---|---|---|
| `PORT_A`、`PORT_B` | 28080、28081 | A と B の入口 |
| `PORT_PU_ADMIN` | 28100-28105 | PU に直接つなぐポート（`/admin`） |
| `GRID_NET` | 10.231.47 | PU 同士の通信に使うネットワークの先頭 3 つの数字。ほかと重なるときに変える |
| `SBA_IMAGE` | sba-ticket:dev | 使うイメージ |
| `PUMP_MODE`、`HZ_MIN_CLUSTER` | sync、2 | 上の表と同じ。わざと弱めて違いを見るのに使う |

## bench/run.py

| 変数 | 既定 | 意味 |
|---|---|---|
| `RES_DIR` | `results/runs/<target>` | 結果の書き込み先。結果がある実行はスキップされる |
| `REPS`、`RID_FILTER` | グループごと、なし | 繰り返しの回数。実行 ID を絞る正規表現 |
| `QUORUM` | on | `off` で分断保護を外す |
| `A_POOL_TOTAL` | 32 | A の DB 接続数の合計。台数で割って配る |
| `KUBE_CONTEXT` | いまの context（kind は `kind-sba`） | 操作するクラスタ |
| `SBA_HOST` | 172.30.0.2 | k3s: ノードの IP |
| `K6_BIN` | PATH の `k6` | k3s: k6 の場所 |
| `S1_RATES`、`S2_RATE`、`S4_RATE`、`S5_RATE`、`VERIFY_RATE` | [plans.py](../bench/sbabench/plans.py) | k3s のグループの負荷 |
| `NS_A`、`NS_B`、`NH_A`、`NH_B`、`N1000`、`NSTEP_A`、`NSTEP_B` | 同上 | GKE のグループの台数 |
| `DUR`、`STEPS`、`STEP_DUR`、`SMOKE_VUS`、`CRASH_RATE`、`CRASH_SYS`、`PART_RATE`、`PART_HOLD`、`PART_MINORITY` | 同上 | GKE のグループの負荷と障害の条件 |
| `K6_PROM` | なし | 1 で k6 の結果を Prometheus にも送る（監視つきの実行） |
