#!/usr/bin/env python3
"""GKE レポートの表を result.json から生成する。 python3 make_report_tables.py [--write]
--write で REPORT_GKE_JA.md を（上書き）生成。なしなら表だけ標準出力。"""
import glob, json, os, sys, statistics as st, datetime
G = "/workspace/sba-ticket/gke"; RES = G + "/results"
def load(g): return [json.load(open(f)) for f in sorted(glob.glob(f"{RES}/{g}/*/result.json"))]
def mean(v): v = [x for x in v if x is not None]; return sum(v) / len(v) if v else None
def f(x, d=0): return "-" if x is None else f"{x:,.{d}f}"
def cpu(r, comp, key="avg_per_pod"): return (r.get("cpu", {}).get(comp) or {}).get(key)
def thr(r, comp): return (r.get("throttle", {}).get(comp) or {}).get("avg_per_pod")
def table(group, comp):
    rs = load(group)
    if not rs: return "未計測（このステージはまだ結果がありません）\n"
    by = {}
    for r in rs: by.setdefault(r["replicas"], []).append(r)
    L = ["| 台数 | 回数 | rps 平均 | rps 範囲 | p50 ms | p99 ms（最大側） | エラー率 | PU/API CPU 平均 / 最大（コア） | CFS 抑制 s/s | router 最大 | k6 最大 | PG CPU | 売り越し | 成功応答なのに DB に無い席 | クライアントには失敗でも DB に入った席 |",
         "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for n in sorted(by):
        x = by[n]
        L.append("| {} | {} | {} | {}–{} | {} | {} | {}% | {} / {} | {} | {} | {} | {} | {} | {} | {} |".format(
            n, len(x), f(mean([r["k6"]["rps"] for r in x])), f(min(r["k6"]["rps"] for r in x)), f(max(r["k6"]["rps"] for r in x)),
            f(mean([r["k6"]["p50"] for r in x]), 1), f(max(r["k6"]["p99"] for r in x), 0), f(mean([r["k6"]["err_rate"] for r in x]) * 100, 2),
            f(mean([cpu(r, comp) for r in x]), 2), f(mean([cpu(r, comp, "max_pod") for r in x]), 2), f(mean([thr(r, comp) for r in x]), 2),
            f(mean([cpu(r, "router", "max_pod") for r in x]), 2), f(mean([cpu(r, "k6", "max_pod") for r in x]), 2), f(mean([cpu(r, "pg") for r in x]), 2),
            sum(r["oversell_qty"] for r in x), sum(r.get("lost_qty_pos", 0) for r in x), sum(r.get("ghost_qty", 0) for r in x)))
    return "\n".join(L) + "\n"

def cost():
    fx = 161.87
    # 区間ごとの構成（ログの時刻、PROGRESS.md）。単価は COST_PLAN.md（Spot、東京）
    P = {"data": 0.07072, "pu": 0.0146, "load": 0.0292, "mon": 0.03536, "gke": 0.10}
    std = 0.000063562 * 30; bal = 0.000158904 * 30
    def t(s):
        d = 15 if s.startswith("23") else 16
        return datetime.datetime(2026, 12, d, int(s[:2]), int(s[3:5]), int(s[6:8]))
    segs = [
        ("23:59:07", "00:04:34", "クラスタ作成中（管理料のみ計上）", 0, 0, 0, 0),
        ("00:04:34", "00:06:37", "data 1", 1, 0, 0, 0),
        ("00:06:37", "00:08:32", "data 1 + mon 1", 1, 0, 0, 1),
        ("00:08:32", "00:09:59", "data 1 + mon 1 + PU 8", 1, 8, 0, 1),
        ("00:09:59", "00:10:51", "data 1 + PU 8", 1, 8, 0, 0),
        ("00:10:51", "00:25:08", "data 1 + PU 8 + load 2", 1, 8, 2, 0),
        ("00:25:08", "00:25:44", "data 1 + PU 16 + load 2", 1, 16, 2, 0),
        ("00:25:44", "02:46:44", "data 1 + PU 16 + load 4", 1, 16, 4, 0),
    ]
    L = ["見積もりです。実際の請求額は確認していません（Cloud Billing API が無効のため参照できず、有効化もしていません）。",
         "",
         "方法: ログ（jobs/create.log、jobs/pools2.log、jobs/resize.log、finisher の out.log）と PROGRESS.md の時刻で区間を分け、区間ごとのノード構成 × 稼働時間 × 単価を合計しました。単価は COST_PLAN.md に記録した Spot（東京、asia-northeast1）の価格です（c2d-standard-8 $0.07072/時、c2d-highcpu-2 $0.0146/時、c2d-highcpu-4 $0.0292/時、c2d-standard-4 $0.03536/時）。ディスクは各ノードのブートディスク（PU は pd-standard 30GiB、data・load・mon は pd-balanced 30GiB）、GKE 管理料は $0.10/時（無料枠なしの前提）です。為替は 1 USD = 161.87 円（COST_PLAN.md、ECB 参照レート 2026-12-14）を使いました。",
         "",
         "| 区間（JST） | 構成 | 時間 | VM (USD) | ディスク (USD) | 管理料 (USD) |", "|---|---|---|---|---|---|"]
    vm = dk = gk = 0.0
    for a, b, name, d, p_, l, m in segs:
        h = (t(b) - t(a)).total_seconds() / 3600
        v = h * (d * P["data"] + p_ * P["pu"] + l * P["load"] + m * P["mon"])
        k = h * (d * bal + p_ * std + l * bal + m * bal)
        g = h * P["gke"]
        vm += v; dk += k; gk += g
        L.append(f"| {a}–{b} | {name} | {h:.2f} h | {v:.3f} | {k:.3f} | {g:.3f} |")
    tot = vm + dk + gk; jpy = tot * fx
    L += [f"| 合計 | | | {vm:.3f} | {dk:.3f} | {gk:.3f} |", "",
          f"- 合計 約 {tot:.2f} USD ≒ 約 ¥{jpy:,.0f}。Spot 価格の変動と為替差をみて安全係数 ×1.5 をかけると約 ¥{jpy*1.5:,.0f}。",
          "- 上限 ¥3,000（目標 ¥2,000 以下）の範囲内。02:10 時点の途中見積は約 ¥188 だった。",
          "- 注意: 作成中（23:59〜00:04）は管理料だけを数えた。削除開始（02:46:44）から削除完了までの時間は含めていない。どちらも数円程度で、結論は変わらない。",
          "- 外部 IP / LB は使っていないため、その料金は 0。",
          ""]
    return "\n".join(L)

now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M JST")
T = {"scaleB": table("scaleB", "pu"), "hotB": table("hotB", "pu"), "scaleA": table("scaleA", "api-a"), "hotA": table("hotA", "api-a"), "shows1000": table("shows1000", "pu")}
if "--write" not in sys.argv:
    for k, v in T.items(): print("##", k); print(v)
    sys.exit()
open(G + "/REPORT_GKE_JA.md", "w").write(open(G + "/scripts/report_template_ja.md").read().replace("@NOW@", now).replace("@SCALEB@", T["scaleB"]).replace("@HOTB@", T["hotB"]).replace("@SCALEA@", T["scaleA"]).replace("@HOTA@", T["hotA"]).replace("@SHOWS@", T["shows1000"]).replace("@COST@", cost()))
print("wrote REPORT_GKE_JA.md")
