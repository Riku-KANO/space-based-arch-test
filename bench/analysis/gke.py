#!/usr/bin/env python3
"""Tables and charts of the GKE study.

usage: gke.py <results dir> [output dir]      needs matplotlib
Reads <results dir>/<group>/<run>/result.json; writes summary.md, summary.json and charts/*.png."""
import csv, glob, json, os, statistics, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.font_manager as fm
if len(sys.argv) not in (2, 3) or not os.path.isdir(sys.argv[1]):
    sys.exit(__doc__)
RES = sys.argv[1]; OUT = sys.argv[-1]; CH = f"{OUT}/charts"; os.makedirs(CH, exist_ok=True)
plt.rcParams.update({"figure.dpi": 130, "font.size": 10})
for cand in ["Noto Sans CJK JP", "IPAexGothic", "IPAGothic", "TakaoGothic", "Noto Sans JP", "Hiragino Sans"]:
    if any(cand in x.name for x in fm.fontManager.ttflist):
        plt.rcParams["font.family"] = cand; break
COL = {"A": "#2563EB", "B": "#7C3AED", "Bh": "#DB2777", "Ah": "#0EA5E9"}
LOCAL = {"A": {1: 6700, 2: 9200, 4: 7900}, "B": {1: 1900, 2: 3400, 4: 7000}, "Bh": {2: 3600, 4: 6900}}

def load(group):
    out = []
    for f in sorted(glob.glob(f"{RES}/{group}/*/result.json")):
        out.append(json.load(open(f)))
    return out

def agg(runs):
    by = {}
    for r in runs: by.setdefault(r["replicas"], []).append(r)
    rows = []
    for n in sorted(by):
        rs = by[n]
        def med(f): 
            v = [f(r) for r in rs if f(r) is not None]
            return statistics.median(v) if v else None
        def rng(f):
            v = [f(r) for r in rs]; return (min(v), max(v))
        cpu = lambda comp, key="avg_per_pod": med(lambda r: r.get("cpu", {}).get(comp, {}).get(key))
        rows.append({"n": n, "reps": len(rs), "rps": med(lambda r: r["k6"]["rps"]), "rps_range": rng(lambda r: r["k6"]["rps"]),
                     "p50": med(lambda r: r["k6"]["p50"]), "p99": med(lambda r: r["k6"]["p99"]), "err": med(lambda r: r["k6"]["err_rate"]),
                     "oversell": max(r["oversell_qty"] for r in rs), "lost": max(r.get("lost_qty_pos", 0) for r in rs),
                     "cpu_pu": cpu("pu"), "cpu_api": cpu("api-a"), "cpu_pu_max": cpu("pu", "max_pod") or cpu("api-a", "max_pod"),
                     "thr_pu": med(lambda r: (r.get("throttle", {}).get("pu") or r.get("throttle", {}).get("api-a") or {}).get("avg_per_pod")),
                     "cpu_router": cpu("router", "max_pod"), "cpu_k6": cpu("k6", "max_pod"), "cpu_pg": cpu("pg", "max_pod"),
                     "cpu_redpanda": cpu("redpanda", "max_pod"), "cpu_writer": cpu("writer", "max_pod"),
                     "drain_s": med(lambda r: r.get("drain_after_load_s")), "lag_p99_ms": med(lambda r: (r.get("lag") or {}).get("p99_ms")),
                     "lag_max_ms": med(lambda r: (r.get("lag") or {}).get("max_ms"))})
    return rows

S = {k: agg(load(k)) for k in ("scaleB", "hotB", "scaleA", "hotA", "shows1000")}
f1 = lambda x, d=0: "-" if x is None else f"{x:,.{d}f}"
lines = ["# GKE 追試 集計（自動生成: bench/analysis/gke.py）", "",
         "rps は k6 の http_reqs/s 合計（k6 2台）。p50・p99 は全 k6 インスタンスのヒストグラムを足し合わせて求める（旧形式の結果では p50 は中央値の平均、p99 は各インスタンスの最大）。CPU は cadvisor カウンタの区間平均（コア）。", ""]
for k, title in (("scaleB", "B（SBA）一様負荷"), ("hotB", "B 人気公演 90%"), ("scaleA", "A（PostgreSQL 行ロック）一様負荷"), ("hotA", "A 人気公演 90%"), ("shows1000", "B 公演数 1000（一様）")):
    if not S[k]: continue
    lines += [f"## {title}", "", "| 台数 | 回数 | rps（中央値） | rps 範囲 | p50 ms | p99 ms | エラー率 | PU/API CPU 平均 | 最大 | 抑制 s/s | router 最大 | k6 最大 | PG | Redpanda | writer | 反映待ち s | DB lag p99 ms |",
              "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in S[k]:
        lines.append(f"| {r['n']} | {r['reps']} | {f1(r['rps'])} | {f1(r['rps_range'][0])}–{f1(r['rps_range'][1])} | {f1(r['p50'],1)} | {f1(r['p99'],1)} | {f1((r['err'] or 0)*100,2)}% | "
                     f"{f1(r['cpu_pu'] or r['cpu_api'],2)} | {f1(r['cpu_pu_max'],2)} | {f1(r['thr_pu'],2)} | {f1(r['cpu_router'],2)} | {f1(r['cpu_k6'],2)} | {f1(r['cpu_pg'],2)} | {f1(r['cpu_redpanda'],2)} | {f1(r['cpu_writer'],2)} | {f1(r['drain_s'],0)} | {f1(r['lag_p99_ms'],0)} |")
    lines.append("")

# failures
def recovery(tl, t_fault, pre_ok):
    secs = sorted(tl)
    for s in secs:
        if s < t_fault: continue
        win = [tl.get(s + i) for i in range(5)]
        if all(w is not None and w["errors"] == 0 and (w["ok"] + w["sold_out"]) >= 0.8 * pre_ok for w in win):
            return s - t_fault
    return None

FAIL = []
for d in sorted(glob.glob(f"{RES}/crash/*/") + glob.glob(f"{RES}/part/*/")):
    if not os.path.exists(d + "result.json"): continue
    r = json.load(open(d + "result.json"))
    tl = {}
    if os.path.exists(d + "timeline.csv"):
        for row in csv.DictReader(open(d + "timeline.csv")):
            tl[int(row["sec"])] = {k: float(v) for k, v in row.items()}
    ev = [e for e in r["events"] if e.get("event") != "members"]
    tf = ev[0]["t"] if ev else None
    pre = [tl[s]["ok"] + tl[s]["sold_out"] for s in tl if tf and 10 <= s < tf - 1]
    pre_ok = statistics.mean(pre) if pre else 0
    rec = recovery(tl, int(tf), pre_ok) if tf else None
    err_total = sum(v["errors"] for v in tl.values())
    err_secs = [s for s, v in tl.items() if v["errors"] > 0]
    FAIL.append({"rid": r["rid"], "group": r["group"], "system": r["system"], "fault_t": tf, "recovery_s": rec, "errors": r["k6"]["failed"],
                 "err_window": (min(err_secs) - int(tf), max(err_secs) - int(tf)) if err_secs and tf else None,
                 "lost_qty": r.get("lost_qty"), "grid_vs_db_qty": r.get("grid_vs_db_qty"), "oversell_shows": r["oversell_shows"],
                 "oversell_qty": r["oversell_qty"], "capacity": r.get("capacity_total"), "db_sold": r["db_sold_qty"],
                 "client_ok_qty": r["k6"]["client_ok_qty"], "dup": r.get("duplicates"), "p99": r["k6"]["p99"], "max_ms": r["k6"]["max"],
                 "grid_members": r.get("grid_members"), "grid_missing_keys": r.get("grid_missing_keys"), "events": ev,
                 "members": [e for e in r["events"] if e.get("event") == "members"], "dir": d})
if FAIL:
    lines += ["## 障害テスト", "", "| run | 障害発生 s | 復旧 s | エラー数 | エラー期間（障害後 s） | 成功応答なのに DB に無い席 | グリッドと DB の差 | 売り越し公演 | 売り越し席 | 定員 | DB 販売席 | p99 ms |",
              "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for f in FAIL:
        lines.append(f"| {f['rid']} | {f1(f['fault_t'],1)} | {f1(f['recovery_s'])} | {f['errors']:.0f} | {f['err_window']} | {f['lost_qty']} | {f['grid_vs_db_qty']} | {f['oversell_shows']} | {f['oversell_qty']} | {f['capacity']} | {f['db_sold']} | {f1(f['p99'],0)} |")
    lines.append("")
open(f"{OUT}/summary.md", "w").write("\n".join(lines) + "\n")
json.dump({"tables": S, "failures": [{k: v for k, v in f.items() if k != "dir"} for f in FAIL]}, open(f"{OUT}/summary.json", "w"), indent=1, default=str)

# ---------------- charts
def xs(rows, key="rps"): return [r["n"] for r in rows if r[key]], [r[key] for r in rows if r[key]]
# 1. throughput vs replicas
fig, ax = plt.subplots(figsize=(8, 4.6))
for k, lab, c in (("scaleB", "B（SBA）GKE", COL["B"]), ("scaleA", "A（PostgreSQL 行ロック）GKE", COL["A"])):
    rows = S[k]
    if rows:
        x, y = xs(rows); ax.plot(x, y, "o-", color=c, lw=2.2, label=lab)
        for r in rows:
            lo, hi = r["rps_range"]; ax.vlines(r["n"], lo, hi, color=c, lw=1)
for k, lab, c in (("B", "B ローカル（1台の PC）", COL["B"]), ("A", "A ローカル（1台の PC）", COL["A"])):
    ax.plot(list(LOCAL[k]), list(LOCAL[k].values()), "s--", color=c, alpha=0.45, label=lab)
ax.set_xlabel("PU / API の台数（GKE は 1 ノード 1 台）"); ax.set_ylabel("処理数（リクエスト/秒）"); ax.set_ylim(0)
ax.set_title("台数を増やしたときの処理数（一様負荷、40 秒 × 2 回の中央値、縦線は範囲）")
ax.grid(alpha=0.3); ax.legend(fontsize=8); fig.tight_layout(); fig.savefig(f"{CH}/gke_throughput_scaling.png"); plt.close(fig)
# 2. hot key
fig, ax = plt.subplots(figsize=(8, 4.6))
for k, lab, c, st in (("scaleB", "B 一様", COL["B"], "o-"), ("hotB", "B 人気公演に 90% 集中", COL["Bh"], "o-"), ("scaleA", "A 一様", COL["A"], "s--"), ("hotA", "A 人気公演に 90% 集中", COL["Ah"], "s--"), ("shows1000", "B 公演数 1000", "#16A34A", "D")):
    if S[k]: x, y = xs(S[k]); ax.plot(x, y, st, color=c, lw=2, label=lab)
ax.set_xlabel("台数"); ax.set_ylabel("リクエスト/秒"); ax.set_ylim(0); ax.grid(alpha=0.3); ax.legend(fontsize=8)
ax.set_title("人気公演への集中（90%）と処理数（GKE）"); fig.tight_layout(); fig.savefig(f"{CH}/gke_hotkey_scaling.png"); plt.close(fig)
# 3. CPU breakdown for B
rows = S["scaleB"]
if rows:
    fig, ax = plt.subplots(figsize=(9, 4.6))
    comps = [("cpu_pu", "PU 平均（上限 1.0）"), ("cpu_pu_max", "PU 最大"), ("cpu_router", "HAProxy 最大/台（上限 4）"), ("cpu_k6", "k6 最大/台（上限 4）"),
             ("cpu_redpanda", "Redpanda（上限 1）"), ("cpu_writer", "writer（上限 1）"), ("cpu_pg", "PostgreSQL（上限 2）")]
    w = 0.11
    for i, (key, lab) in enumerate(comps):
        ax.bar([r["n"] + (i - 3) * w * 1.0 for r in rows], [r[key] or 0 for r in rows], width=w, label=lab)
    ax.set_xticks([r["n"] for r in rows]); ax.set_xlabel("PU 台数"); ax.set_ylabel("CPU（コア）")
    ax.set_title("B の部品ごとの CPU 使用量（一様負荷、中央値）"); ax.grid(alpha=0.3, axis="y"); ax.legend(fontsize=7, ncol=2)
    fig.tight_layout(); fig.savefig(f"{CH}/gke_cpu_breakdown_B.png"); plt.close(fig)
    # 4. DB lag
    fig, ax = plt.subplots(1, 2, figsize=(10, 4))
    x = [r["n"] for r in rows]
    ax[0].plot(x, [(r["lag_p99_ms"] or 0) / 1000 for r in rows], "o-", color=COL["B"], label="p99"); ax[0].plot(x, [(r["lag_max_ms"] or 0) / 1000 for r in rows], "o--", color="gray", label="最大")
    ax[0].set_title("販売から DB 反映までの遅れ（秒）"); ax[0].set_xlabel("PU 台数"); ax[0].legend(); ax[0].grid(alpha=0.3)
    ax[1].bar(x, [r["drain_s"] or 0 for r in rows], color=COL["B"]); ax[1].set_title("負荷終了後、DB に全件入るまでの時間（秒）"); ax[1].set_xlabel("PU 台数"); ax[1].grid(alpha=0.3, axis="y")
    fig.tight_layout(); fig.savefig(f"{CH}/gke_db_lag.png"); plt.close(fig)
# 5. failure timelines
for f in FAIL:
    d = f["dir"]
    if not os.path.exists(d + "timeline.csv"): continue
    rows_ = list(csv.DictReader(open(d + "timeline.csv")))
    sec = [int(r["sec"]) for r in rows_]
    fig, ax = plt.subplots(2, 1, figsize=(9, 5.5), sharex=True)
    ax[0].plot(sec, [float(r["ok"]) for r in rows_], color="green", label="成功 201/秒")
    ax[0].plot(sec, [float(r["sold_out"]) for r in rows_], color="orange", label="売り切れ 409/秒")
    ax[0].plot(sec, [float(r["errors"]) for r in rows_], color="red", label="エラー/秒")
    ax[1].plot(sec, [float(r["p99_ms"]) for r in rows_], color="purple", label="p99"); ax[1].plot(sec, [float(r["p50_ms"]) for r in rows_], color="gray", label="p50")
    ax[1].set_yscale("log"); ax[1].set_ylabel("ms"); ax[1].set_xlabel("経過秒")
    for e in f["events"]:
        for a in ax: a.axvline(e["t"], color="k", ls=":", lw=1)
        lab = "ノード強制再起動" if "sysrq" in e["event"] else ("ネットワーク分断" if e["event"].startswith("partition [") or e["event"].startswith("partition ['") else ("分断解除" if "healed" in e["event"] else e["event"][:20]))
        ax[0].text(e["t"] + 0.5, ax[0].get_ylim()[1] * 0.92, lab, fontsize=8)
    if f["members"]:
        a2 = ax[0].twinx()
        ts_ = [m["t"] for m in f["members"]]
        mins = [min([v for v in m["members"].values() if v] or [0]) for m in f["members"]]
        maxs = [max([v for v in m["members"].values() if v] or [0]) for m in f["members"]]
        a2.step(ts_, mins, where="post", color="#0F766E", alpha=0.6, label="Hazelcast メンバー数（最小）")
        a2.step(ts_, maxs, where="post", color="#0F766E", ls="--", alpha=0.6, label="（最大）")
        a2.set_ylim(0, 6); a2.set_ylabel("メンバー数"); a2.legend(loc="lower right", fontsize=7)
    ax[0].legend(fontsize=8, loc="center right"); ax[0].grid(alpha=0.3); ax[1].legend(fontsize=8); ax[1].grid(alpha=0.3)
    ttl = {"crash": "ノード障害（PU/API が載ったノードを強制再起動）", "part": "ネットワーク分断（PU 2台 | 2台）"}[f["group"]]
    ax[0].set_title(f"{ttl}: {f['rid']}")
    fig.tight_layout(); fig.savefig(f"{CH}/gke_failure_{f['rid']}.png"); plt.close(fig)
print(open(f"{OUT}/summary.md").read())
