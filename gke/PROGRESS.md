# GKE 追試 PROGRESS（再開用メモ）

- クラスタ: sba-gke / asia-northeast1-b / project space-based-arch-test
- kubeconfig: ~/.kube/config（gcloud get-credentials。中身は表示しない）
- 安全タイマー: PID 1448606（setsid, ログ /workspace/sba-ticket/gke/timer/timer.log）、期限 2026-12-16 03:58:34 JST（epoch 1797361114）で clusters delete。
  - 取り消し: kill 1448606（作業終了・手動削除後）
- コスト計画: COST_PLAN.md

## 手順ログ
- 23:58 JST 安全タイマー起動（クラスタ作成前に起動して作成失敗時も確実に消す）
- 23:59 JST クラスタ作成開始（scripts/create_cluster.sh、ログ jobs/create.log）
- 00:04 JST クラスタ作成完了（control plane + data プール 1台）。pu/load/mon プール作成中
- 00:05 JST pu/load プール作成が失敗: グローバル quota CPUS_ALL_REGIONS = 32 vCPU（リージョンの CPUS 100 とは別）。
  → 構成変更: data c2d-standard-8 ×1 (8) + pu c2d-highcpu-2 ×8 (16) + load c2d-highcpu-4 ×2 (8) = 32 vCPU。mon プールは削除し、監視は data ノードへ。
  → PU は最大 8 台まで別ノード。router 1台・k6 1台（それぞれ専用ノード）。
- 00:11 JST 全プール作成・デプロイ完了（pu 00:08, load 00:10, mon は 00:06–00:09 のみ存在）。smoke 開始
- 00:24 JST quota CPUS_ALL_REGIONS 64 を確認（使用 32）。pu 8→16、load 2→4 にリサイズ開始（合計 56 vCPU）。smoke: B r2=1680 rps p50 127ms（遅い、原因調査中）、A r2=4603 rps
- 00:33 JST router 2台・k6 2台に拡張。PU は c2d-highcpu-2 上で limit 1 CPU（ローカルと同じ）で CFS 制限に当たっている（cpu.max=1core、throttled 多い）。本計測開始: scripts/run_all.sh（ログ jobs/run_all.log）
- 00:45 JST scaleB rep1 進行中（2:2933, 4:3873, 6:5905, 8:7094 rps）。p99 ~1s の裾あり（HAProxy 側の接続エラーなし、PU 平均応答 10ms）。分析: scripts/analyze_gke.py、スクショ: scripts/grafana_shots_gke.py（run_all 完了後）
- 01:16 JST（引き継ぎ）前任ワーカーが中断。run_all.sh (PID 1478227) は継続中: scaleB 2 回完了（16台 13130/15000 rps）、hotB 実行中。残り: hotB→scaleA→hotA→shows1000→crash→part→showcase。引き継ぎ後は完了待ち、その後 analyze/grafana/REPORT/削除

## 02:10 JST 引き継ぎ（finisher ワーカー）
- run_all.sh (PID 1478227) は継続中。完了: scaleB(2回) / hotB(2回) / scaleA(2回) / hotA(rep1 のみ。台数 2, 8) / shows1000(B r16 rep1: 13,303 rps、エラー 0)。02:08 から crash（B r4 rep1）に入った。残り: crash（B×2 + A×1）→ part（B×2、PU を分断用 sidecar 付きに差し替える）→ showcase（B 2/4/8/16 + A 2/8、監視付き）。
- 所要見積（実測: scale/hot の 1 実行 ≒ 2〜4 分、shows1000 は warm-up 込み 4 分）: crash 3 実行 ×約 5〜6 分 ≒ 17 分 → 02:26 / part 約 15 分（差し替えと warm-up 含む）→ 02:41 / showcase 6 実行 ×約 3 分 ≒ 18 分 → 約 03:00。03:20 までに終わる見込みなのでスキップなし。
- スキップが必要になった場合の優先順位: hotA > crash > part > shows1000 > showcase の順に残す（後ろから切る）。安全な切り方: 「done」行が出た直後（実行と実行のあいだ）に、いま動いている run_gke.py の PID だけを kill -TERM する。run_all.sh は次の行（次のステージ）へ進む。中断した実行の結果ディレクトリは作りかけで result.json が無いだけ（再実行時は自動でやり直し）。run_all.sh 本体（PID 1478227）は kill しない（finisher がこの PID の終了を待つため）。
- 03:25 JST のハード期限: finisher が run_all.sh（先）と run_gke.py（後）を実行と実行のあいだに止める（最長 6 分待つ）。ログが 15 分更新されなければ「ハング」とみなして同様に止める。
- finisher: /workspace/jobs/sba-gke-finish/run.sh（pid / out.log / exit / done）。02:07:32 起動。処理: run_all 完了待ち → results/cluster_dump/ へ Pod ログ・イベント・Prometheus TSDB（tar.gz）を保存 → analyze_gke.py → grafana_shots_gke.py + 全期間のスクショ → クラスタ削除（3 回まで再試行）→ 残り（名前 gke-sba-gke* のディスク、sba-gke に関する転送ルール・静的アドレス・ファイアウォール）を削除 → inventory_after.txt に一覧 → すべて 0 件のときだけ安全タイマー 1448606 を kill。0 件でなければタイマーを残す（03:58 に削除を再試行）。exit=0 が成功、1 が「残りあり」。
- 事前テスト: analyze_gke.py を現状データで実行（成功、charts/ 4 枚）。Grafana は port-forward + shot.mjs で 1 枚撮影できることを確認。Prometheus Pod に tar/gzip があることを確認（TSDB 約 157MB）。クラスタ削除・リソース削除そのものは実行していない（構文は bash -n で確認、ディスクのフィルタは一覧で確認のみ）。
- 異常値の解明: 負の lost = クライアントは成功と受け取っていないのに DB に入った席。B-r16-hot90 rep1 は k6 の 5 秒タイムアウト 2,396 件がサーバー側ではコミット済み（DB の行数 460,705 = k6 の送信数。5,959 席 / 2,396 件 ≒ 2.49 席で平均と一致）。欠落・二重売りではない。A-r16 rep1 の -1 も 1 件の同種。詳細は REPORT_GKE_JA.md 第 8 節。
- 注意: PG の Pod 上限は 2 CPU（k8s/00-base.yaml）。A の PG CPU は 1.5〜1.8 コアで上限に近い（REPORT 第 6, 9 節）。
- REPORT_GKE_JA.md: ドラフト作成済み。表は python3 scripts/make_report_tables.py --write で再生成（テンプレートは scripts/report_template_ja.md。手で編集した内容は再生成で上書きされるので、手編集は REPORT 側ではなくテンプレートに入れる）。crash / part / showcase の節は「未計測」のまま。
- 残り作業: finisher 完了後に REPORT の第 7 節（障害テスト）と第 11 節を埋める。サービスアカウント sba-bot とキーは削除しない（ユーザーと相談して削除）。
