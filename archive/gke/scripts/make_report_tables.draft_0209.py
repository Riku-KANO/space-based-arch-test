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
    fx = 161.87; rate = 0.576
    t_resize = datetime.datetime(2026, 12, 16, 0, 24)
    end = datetime.datetime.now(); done = ""
    inv = G + "/inventory_after.txt"
    if os.path.exists(inv) and "VERIFIED_CLEAN" in open(inv).read():
        end = datetime.datetime.fromtimestamp(os.path.getmtime(inv)); done = "（クラスタ削除確認済みの時刻まで）"
    h = (end - t_resize).total_seconds() / 3600
    usd = 0.15 + h * rate   # 00:24 までは COST_PLAN の表の累計（約 0.15 USD）
    jpy = usd * fx
    return ("COST_PLAN.md の単価（Spot、東京。為替 1 USD = 161.87 円）で、ノード時間 × 単価から見積もった値です。実際の請求は Google の換算と Spot 価格で変わります。\n\n"
            "| 項目 | 値 |\n|---|---|\n| 00:24 までの累計 | 約 0.15 USD（約 ¥24〜30） |\n"
            "| 00:24 以降の構成 | 0.576 USD/時（約 ¥93/時）: data 1 + PU 16 + load 4、ディスクと管理料込み |\n"
            f"| 00:24 から {end.strftime('%H:%M')} まで{done} | {h:.2f} 時間 → 約 {h*rate:.2f} USD |\n"
            f"| 累計見積 | 約 {usd:.2f} USD ≒ ¥{jpy:,.0f}（安全係数 ×1.5 で ¥{jpy*1.5:,.0f}） |\n"
            "| 上限 | ¥3,000（目標 ¥2,000 以下）。安全タイマーは 03:58 JST に強制削除 |\n")

now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M JST")
T = {"scaleB": table("scaleB", "pu"), "hotB": table("hotB", "pu"), "scaleA": table("scaleA", "api-a"), "hotA": table("hotA", "api-a"), "shows1000": table("shows1000", "pu")}
if "--write" not in sys.argv:
    for k, v in T.items(): print("##", k); print(v)
    sys.exit()
open(G + "/REPORT_GKE_JA.md", "w").write(open(G + "/scripts/report_template_ja.md").read().replace("@NOW@", now).replace("@SCALEB@", T["scaleB"]).replace("@HOTB@", T["hotB"]).replace("@SCALEA@", T["scaleA"]).replace("@HOTA@", T["hotA"]).replace("@SHOWS@", T["shows1000"]).replace("@COST@", cost()))
print("wrote REPORT_GKE_JA.md")
