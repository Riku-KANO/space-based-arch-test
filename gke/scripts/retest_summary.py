#!/usr/bin/env python3
"""Summary of the retest results (gke/RETEST_RUNBOOK.md).
  retest_summary.py table  [RES_DIR]   -> markdown tables on stdout
  retest_summary.py pick-pool [RES_DIR] -> prints the A_POOL_TOTAL with the highest max throughput (pool test runs)
Pass criteria for a step (decided 2026-12-17): pooled p99 <= 100 ms and (failed + dropped) <= 0.1 %."""
import csv, glob, json, os, re, statistics, sys

P99_MAX = float(os.environ.get("P99_MAX_MS", "100"))
ERR_MAX = float(os.environ.get("ERR_MAX", "0.001"))

def load(res):
    out = []
    for f in sorted(glob.glob(f"{res}/*/*/result.json")):
        if ".failed" in f: continue
        r = json.load(open(f)); r["_dir"] = os.path.dirname(f); out.append(r)
    return out

def max_rate(r):
    """Highest total arrival rate whose step passes; None when even the first step fails."""
    best = None
    for st in r["k6"].get("steps", []):
        total = st["rate_per_instance"] * st["instances"]
        sent = st["measured"] + st["dropped"]
        err = st["dropped"] / sent if sent else 1
        if st["p99"] is not None and st["p99"] <= P99_MAX and err <= ERR_MAX:
            best = (total, st["p99"], st["p50"])
        else:
            break
    return best

def recovery_s(r):
    """Seconds from the fault until answered requests (201 + 409) are back to 95 % of the pre-fault level for 3 s."""
    fe = [e for e in r.get("events", []) if any(k in e.get("event", "") for k in ("reboot", "kill -9", "partition ["))]
    tl = os.path.join(r["_dir"], "timeline.csv")
    if not fe or not os.path.exists(tl): return None
    t_f = fe[0]["t"]
    rows = [(int(x["sec"]), int(x["ok"]) + int(x["sold_out"])) for x in csv.DictReader(open(tl))]
    base = [v for s, v in rows if 10 <= s < t_f]
    if not base: return None
    lvl = 0.95 * statistics.mean(base)
    after = [(s, v) for s, v in rows if s >= t_f]
    for i in range(len(after) - 2):
        if all(v >= lvl for _, v in after[i:i + 3]): return round(after[i][0] - t_f, 1)
    return None

def table(res):
    rs = load(res)
    steps = [r for r in rs if r["k6env"].get("MODE") == "steps"]
    print(f"# 再試験の集計（{res}）\n\n合格: 段ごとの p99 ≤ {P99_MAX:g}ms かつ 未送信 ≤ {ERR_MAX:.1%}。最大処理量は合格した最後の段の到着率（合計）。\n")
    print("## 処理量（開いたモデル）\n\n| 条件 | 回数 | 最大処理量 中央値 req/s | 各回 | その段の p99 ms | 最上段まで合格 | Spot 疑い |\n|---|---|---|---|---|---|---|")
    groups = {}
    for r in steps:
        key = re.sub(r"-rep\d+$", "", r["rid"]); groups.setdefault(key, []).append(r)
    for key in sorted(groups, key=lambda k: (k[0], "hot" in k, "pool" in k, int(re.search(r"-r(\d+)", k).group(1)))):
        g = groups[key]; m = [max_rate(r) for r in g]
        vals = [x[0] for x in m if x]
        top = [r["k6"]["steps"][-1]["rate_per_instance"] * r["k6"]["steps"][-1]["instances"] for r in g]
        topok = sum(1 for x, t in zip(m, top) if x and x[0] == t)
        print(f"| {key} | {len(g)} | {statistics.median(vals) if vals else '-':,} | {', '.join(f'{x[0]:,}' if x else '最初の段で不合格' for x in m)} | "
              f"{', '.join(str(x[1]) if x else '-' for x in m)} | {topok}/{len(g)} | {sum(1 for r in g if r.get('spot_suspect'))} |")
    print("\n## 売り切れ・障害\n\n| 試験 | 売り越し 席 | メモリとDBの差 席 | 返答済みでDBにない 席 | 重複ID | 失敗+未送信 | 結果不明 | 分断で拒否 | 復旧 s | Spot 疑い |\n|---|---|---|---|---|---|---|---|---|---|")
    for r in rs:
        if r["k6env"].get("MODE") == "steps" or r["group"] == "smoke": continue
        k = r["k6"]
        print(f"| {r['rid']} | {r['oversell_qty']} | {r.get('grid_vs_db_qty', '-')} | {r.get('lost_qty_pos', '-')} | {r.get('dup_ids', '-')} | "
              f"{k['err_rate']:.2%} | {k.get('indeterminate', 0)} | {k.get('no_quorum', 0)} | {recovery_s(r) if recovery_s(r) is not None else '-'} | "
              f"{', '.join(r.get('spot_suspect') or []) or '-'} |")

def pick_pool(res):
    best = None
    for r in load(res):
        m = re.search(r"-pool(\d+)-", r["rid"])
        if not m: continue
        x = max_rate(r); score = (x[0], -x[1]) if x else (0, 0)
        if best is None or score > best[0]: best = (score, int(m.group(1)))
    print(best[1] if best else 32)

if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "table"
    res = sys.argv[2] if len(sys.argv) > 2 else os.environ.get("RES_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results_retest"))
    {"table": table, "pick-pool": pick_pool}[cmd](res)
