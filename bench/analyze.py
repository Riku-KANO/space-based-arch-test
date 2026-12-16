#!/usr/bin/env python3
"""Aggregate results/*/*/result.json into results/summary.md, results/summary.json and charts/*.png."""
import glob, json, os, re, statistics as st
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = "/workspace/sba-ticket"
RES = os.environ.get("RES_DIR", f"{ROOT}/results"); CH = os.environ.get("CHART_DIR", f"{ROOT}/charts")
os.makedirs(CH, exist_ok=True)
COL = {"A": "#d1495b", "B": "#00798c"}
LBL = {"A": "A: PostgreSQL 行ロック", "B": "B: SBA (Hazelcast PU)"}

# results/<group>/<run> is the main sweep (v1). results/v2/<group>/<run> are targeted re-runs (router health-check fix, extra
# per-second data); a v2 run replaces the v1 run with the same id.
byid = {}
for f in sorted(glob.glob(f"{RES}/*/*/result.json")) + sorted(glob.glob(f"{RES}/v2/*/*/result.json")):
    if "/_discarded/" in f or "/v1/" in f: continue
    r = json.load(open(f)); r["dir"] = os.path.dirname(f); byid[(r["group"], r["rid"])] = r
runs = list(byid.values())

def key(r):
    return re.sub(r"-rep\d+$", "", r["rid"])

def ms(vals):
    vals = [v for v in vals if v is not None]
    if not vals: return (None, None)
    return (st.mean(vals), st.stdev(vals) if len(vals) > 1 else 0.0)

def resources(r):
    """Mean CPU cores / peak memory per component during the load window."""
    p = f"{r['dir']}/resources.csv"
    if not os.path.exists(p): return {}
    df = pd.read_csv(p)
    df = df[(df.t >= r["t0"] + 3) & (df.t <= r["t0"] + r["load_seconds"] - 1)]
    df["comp"] = df["name"].str.replace(r"-[a-z0-9]+-[a-z0-9]+$", "", regex=True)
    per_t = df.groupby(["comp", "t"]).agg(cpu=("cpu_cores", "sum"), mem=("mem_mb", "sum")).reset_index()
    per_t["tb"] = per_t["t"].round(0)
    out = {}
    for comp, g in per_t.groupby("comp"):
        gg = g.groupby("tb").agg(cpu=("cpu", "sum"), mem=("mem", "sum"))
        out[comp] = {"cpu": float(gg.cpu.mean()), "mem_peak": float(gg.mem.max())}
    return out

for r in runs:
    r["res"] = resources(r)

groups = {}
for r in runs:
    groups.setdefault((r["group"], key(r)), []).append(r)

def agg(rs):
    k = lambda f: ms([f(r) for r in rs])
    a = {"n": len(rs), "system": rs[0]["system"], "replicas": rs[0]["replicas"],
         "rps": k(lambda r: r["k6"]["rps"]), "goodput": k(lambda r: r["k6"]["rps"] * (1 - r["k6"]["err_rate"])), "ok_rps": k(lambda r: r["k6"]["ok_rps"]),
         "p50": k(lambda r: r["k6"]["p50"]), "p95": k(lambda r: r["k6"]["p95"]), "p99": k(lambda r: r["k6"]["p99"]),
         "err": k(lambda r: r["k6"]["err_rate"] * 100),
         "oversell": sum(r["oversell_qty"] for r in rs) + sum(r.get("oversell_grid_shows", 0) or 0 for r in rs) + sum(r.get("grid_negative", 0) or 0 for r in rs),
         "dup_ids": sum(r["dup_ids"] for r in rs), "dups_deduped": sum(r.get("duplicates") or 0 for r in rs),
         "lost": [max(0, r["lost_qty"]) for r in rs], "ghost": [max(0, -r["lost_qty"]) for r in rs], "grid_vs_db": [r.get("grid_vs_db_qty") for r in rs],
         "sold_out_exact": [r.get("sold_out_exact") for r in rs],
         "lag_p50": k(lambda r: r.get("lag", {}).get("p50_ms")), "lag_p99": k(lambda r: r.get("lag", {}).get("p99_ms")),
         "lag_max": k(lambda r: r.get("lag", {}).get("max_ms")),
         "drain": k(lambda r: r.get("drain_after_load_s")),
         "app_cpu": k(lambda r: r["res"].get("pu" if r["system"] == "B" else "api-a", {}).get("cpu")),
         "pg_cpu": k(lambda r: r["res"].get("pg", {}).get("cpu")),
         "infra_cpu": k(lambda r: sum(r["res"].get(c, {}).get("cpu", 0) for c in ("redpanda", "writer"))),
         "host_cpu": k(lambda r: r["res"].get("_host", {}).get("cpu")),
         "app_mem": k(lambda r: r["res"].get("pu" if r["system"] == "B" else "api-a", {}).get("mem_peak")),
         }
    a["cv_rps"] = (a["rps"][1] / a["rps"][0] * 100) if a["rps"][0] else None
    tot = [(r["res"].get("pu" if r["system"] == "B" else "api-a", {}).get("cpu", 0) + sum(r["res"].get(c, {}).get("cpu", 0) for c in ("pg", "redpanda", "writer", "router"))) / max(r["k6"]["rps"], 1) * 1000 for r in rs]
    a["cpu_ms_per_req"] = ms(tot)
    return a

A = {gk: agg(rs) for gk, rs in groups.items()}

def f(v, d=1):
    if v is None or v[0] is None: return "-"
    return f"{v[0]:.{d}f} ± {v[1]:.{d}f}"

lines = ["# 集計結果（自動生成: bench/analyze.py）", "",
         "値は「平均 ± 標準偏差」（n = 反復回数）。レイテンシは ms、CPU はコア数。",
         "goodput = エラー（タイムアウト・5xx・接続失敗）を除いた応答数/秒（201 と 409 売切を含む）。⚠ はエラー率 1% 超で、RPS をそのまま比較できない行。", ""]
def table(group, title, extra=()):
    rows = sorted([(k2, a) for (g, k2), a in A.items() if g == group], key=lambda x: (x[1]["system"], x[1]["replicas"], x[0]))
    if not rows: return
    lines.append(f"## {title}"); lines.append("")
    hdr = ["run", "n", "RPS(全応答)", "goodput(エラー除く)", "201/s", "p50", "p95", "p99", "エラー%", "RPS CV%", "app CPU", "PG CPU", "pump CPU", "CPU ms/req"] + [e[0] for e in extra]
    lines.append("| " + " | ".join(hdr) + " |"); lines.append("|" + "---|" * len(hdr))
    for k2, a in rows:
        vals = [k2 + (" ⚠" if (a["err"][0] or 0) > 1 else ""), str(a["n"]), f(a["rps"], 0), f(a["goodput"], 0), f(a["ok_rps"], 0), f(a["p50"]), f(a["p95"]), f(a["p99"]), f(a["err"], 2),
                f"{a['cv_rps']:.1f}" if a["cv_rps"] is not None else "-", f(a["app_cpu"], 2), f(a["pg_cpu"], 2), f(a["infra_cpu"], 2), f(a["cpu_ms_per_req"], 2)]
        vals += [e[1](a) for e in extra]
        lines.append("| " + " | ".join(vals) + " |")
    lines.append("")

cons = [("oversell", lambda a: str(a["oversell"])), ("重複ID", lambda a: str(a["dup_ids"])), ("lost(qty)", lambda a: ",".join(map(str, a["lost"]))), ("ghost(qty)", lambda a: ",".join(map(str, a["ghost"]))),
        ("grid−DB", lambda a: ",".join("-" if x is None else str(x) for x in a["grid_vs_db"]))]
lagc = [("lag p50", lambda a: f(a["lag_p50"], 0)), ("lag p99", lambda a: f(a["lag_p99"], 0)), ("lag max", lambda a: f(a["lag_max"], 0))]
table("s1scale", "シナリオ1b: スケーリング（クローズドループ 256 VU, 30 秒, 均等 100 公演）", cons + lagc)
table("s1lat", "シナリオ1a: 定常負荷（固定 RPS, 30 秒, レプリカ 2）", cons + lagc)
table("s2", "シナリオ2: スパイク（0→目標 RPS を 2 秒, 20 秒維持, 10 公演 × 3,000 席）", cons + [("完売で席数ちょうど", lambda a: ",".join(str(x) for x in a["sold_out_exact"]))] + lagc)
table("s3", "シナリオ3: ホットキー（90% が公演 1, 256 VU, 30 秒）", cons + lagc)

# ---- failure scenarios: per-run detail
def tl(r):
    p = f"{r['dir']}/timeline.csv"
    return pd.read_csv(p) if os.path.exists(p) else None

def recovery(r, fault_t, rate):
    df = tl(r)
    if df is None: return None, None
    df = df[df.sec >= int(fault_t)]
    bad = df[(df.errors > 0) | ((df.ok + df.sold_out) < 0.9 * rate)]
    bad = bad[bad.sec < df.sec.max() - 1]
    if bad.empty: return 0.0, 0
    last_bad = bad.sec.max()
    return float(last_bad + 1 - fault_t), int(df[df.sec <= last_bad].errors.sum())

def catchup(r, ready_t):
    p = f"{r['dir']}/lag.csv"
    if not os.path.exists(p): return None
    df = pd.read_csv(p)
    late = df[df.max_lag_ms > 1000]
    if late.empty: return 0.0
    done = (late.sec + late.max_lag_ms / 1000).max()
    return float(done - ready_t)

fail_rows = []
for r in runs:
    if r["group"] not in ("s4", "s5"): continue
    rate = int(r["k6env"]["RATE"])
    ev = {e["event"].split()[0] + ("_ready" if e["event"].endswith("ready") else "") + ("_up" if e["event"].endswith("to 1") else ""): e["t"] for e in r["events"]}
    ft = r["events"][0]["t"] if r["events"] else None
    rec, errs = recovery(r, ft, rate) if ft is not None else (None, None)
    row = {"group": r["group"], "rid": r["rid"], "system": r["system"], "fault_t": ft, "recovery_s": rec, "errors_after_fault": errs,
           "err_rate": r["k6"]["err_rate"] * 100, "lost": max(0, r["lost_qty"]), "grid_vs_db": r.get("grid_vs_db_qty"), "dups_deduped": r.get("duplicates"),
           "dup_ids": r["dup_ids"], "oversell": r["oversell_qty"], "p99": r["k6"]["p99"], "client_ok_qty": r["k6"]["client_ok_qty"], "ghost": max(0, -r["lost_qty"]),
           "db_sold": r["db_sold_qty"], "grid_sold": r.get("grid_sold_qty"), "drain": r.get("drain_after_load_s"),
           "lag_max": r.get("lag", {}).get("max_ms"), "pump": r.get("pump"), "events": r["events"]}
    if r["group"] == "s5":
        ready = [e["t"] for e in r["events"] if e["event"] == "pg ready"]
        row["pg_ready_t"] = ready[0] if ready else None
        row["catchup_s"] = catchup(r, ready[0]) if (ready and r["system"] == "B") else None
        stop = r["events"][0]["t"]
        df = tl(r)
        if df is not None:
            w = df[(df.sec >= stop) & (df.sec <= (ready[0] if ready else stop + 30))]
            row["ok_during_outage_per_s"] = float(w.ok.mean()) if len(w) else None
            row["err_during_outage_per_s"] = float(w.errors.mean()) if len(w) else None
    fail_rows.append(row)

if fail_rows:
    lines.append("## シナリオ4: PU / A インスタンスを 1 台 kill -9（1,000 RPS, 60 秒, 20 秒時点）"); lines.append("")
    lines.append("| run | 復旧まで(s) | 障害後エラー数 | エラー% | p99 | client OK qty | DB qty | grid qty | lost(OK なのに DB に無い) | ghost(DB にあるが 201 を見ていない) | grid−DB | 重複(除去) | oversell |")
    lines.append("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for x in [x for x in fail_rows if x["group"] == "s4"]:
        lines.append(f"| {x['rid']} | {x['recovery_s']:.1f} | {x['errors_after_fault']} | {x['err_rate']:.2f} | {x['p99']:.0f} | {x['client_ok_qty']} | {x['db_sold']} | {x['grid_sold']} | {x['lost']} | {x['ghost']} | {x['grid_vs_db']} | {x['dups_deduped']} | {x['oversell']} |")
    lines.append("")
    lines.append("## シナリオ5: PostgreSQL 停止（1,000 RPS, 90 秒, 20 秒で停止 → 50 秒で再開）"); lines.append("")
    lines.append("| run | 停止中 成功/s | 停止中 エラー/s | エラー% | 復旧まで(s) | DB 追いつき(s, pg ready 起点) | 最大 lag(ms) | lost | ghost | grid−DB | 重複(除去) | oversell |")
    lines.append("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for x in [x for x in fail_rows if x["group"] == "s5"]:
        o = lambda v, d=1: "-" if v is None else f"{v:.{d}f}"
        lines.append(f"| {x['rid']} | {o(x.get('ok_during_outage_per_s'))} | {o(x.get('err_during_outage_per_s'))} | {x['err_rate']:.2f} | {x['recovery_s']:.1f} | {o(x.get('catchup_s'))} | {o(x['lag_max'],0)} | {x['lost']} | {x['ghost']} | {x['grid_vs_db']} | {x['dups_deduped']} | {x['oversell']} |")
    lines.append("")

open(f"{RES}/summary.md", "w").write("\n".join(lines) + "\n")
json.dump({"agg": {f"{g}/{k2}": a for (g, k2), a in A.items()}, "failures": fail_rows}, open(f"{RES}/summary.json", "w"), indent=1, default=str)

# ---------------------------------------------------------------- charts
plt.rcParams.update({"figure.dpi": 120, "font.size": 9})
try:
    import matplotlib.font_manager as fm
    for cand in ["Noto Sans CJK JP", "Noto Serif CJK JP", "IPAexGothic", "IPAGothic", "TakaoGothic", "Noto Sans JP"]:
        if any(cand in x.name for x in fm.fontManager.ttflist):
            plt.rcParams["font.family"] = cand; break
except Exception:
    pass
JP = plt.rcParams["font.family"] != ["sans-serif"] and plt.rcParams["font.family"] != "sans-serif"
L = (lambda jp, en: jp) if JP else (lambda jp, en: en)
LB = {"A": L(LBL["A"], "A: PostgreSQL row lock"), "B": L(LBL["B"], "B: SBA (Hazelcast PUs)")}

# 1. latency vs RPS
pts = {"A": [], "B": []}
for (g, k2), a in A.items():
    if g != "s1lat": continue
    rate = int(re.search(r"rate(\d+)", k2).group(1))
    pts[a["system"]].append((rate, a))
if any(pts.values()):
    fig, ax = plt.subplots(1, 3, figsize=(13, 4))
    for s, p in pts.items():
        p.sort(key=lambda x: x[0]); x = [q[0] for q in p]
        for i, (m, title) in enumerate([("p50", "p50"), ("p99", "p99")]):
            ax[i].errorbar(x, [q[1][m][0] for q in p], yerr=[q[1][m][1] for q in p], marker="o", capsize=3, color=COL[s], label=LB[s])
            ax[i].set_yscale("log"); ax[i].set_xlabel(L("目標 RPS", "target RPS")); ax[i].set_ylabel(f"{title} latency (ms)"); ax[i].set_title(title); ax[i].grid(alpha=.3)
        ax[2].errorbar(x, [q[1]["ok_rps"][0] + 0 for q in p], yerr=[q[1]["ok_rps"][1] for q in p], marker="o", capsize=3, color=COL[s], label=LB[s])
    ax[2].plot([0, max(max(q[0] for q in pts[s]) for s in pts if pts[s])], [0, max(max(q[0] for q in pts[s]) for s in pts if pts[s])], "k--", lw=.8, label=L("理想 (=目標)", "ideal"))
    ax[2].set_xlabel(L("目標 RPS", "target RPS")); ax[2].set_ylabel(L("成功した予約/秒", "successful reservations/s")); ax[2].set_title(L("達成スループット", "achieved throughput")); ax[2].grid(alpha=.3)
    ax[0].legend(); ax[2].legend()
    fig.suptitle(L("シナリオ1a: レイテンシ vs RPS（レプリカ 2, 3 回平均, エラーバー=標準偏差）", "Scenario 1a: latency vs RPS (2 replicas, mean of 3, error bar = stdev)"))
    fig.tight_layout(); fig.savefig(f"{CH}/latency_vs_rps.png"); plt.close(fig)

# 2. throughput scaling (uniform and hot key)
fig, ax = plt.subplots(1, 2, figsize=(11, 4))
for i, (g, title) in enumerate([("s1scale", L("均等 100 公演", "uniform 100 shows")), ("s3", L("ホットキー (90% が 1 公演)", "hot key (90% on one show)"))]):
    for s in "AB":
        p = sorted([(a["replicas"], a) for (gg, k2), a in A.items() if gg == g and a["system"] == s], key=lambda x: x[0])
        if not p: continue
        ax[i].errorbar([q[0] for q in p], [q[1]["goodput"][0] for q in p], yerr=[q[1]["goodput"][1] for q in p], marker="o", capsize=3, color=COL[s], label=LB[s])
        for q in p:
            if (q[1]["err"][0] or 0) > 1: ax[i].annotate(f"err {q[1]['err'][0]:.0f}%", (q[0], q[1]["goodput"][0]), fontsize=7, color=COL[s])
    ax[i].set_xticks([1, 2, 4]); ax[i].set_xlabel(L("レプリカ数（各 1 CPU 上限）", "replicas (1 CPU limit each)")); ax[i].set_ylabel(L("goodput（エラー除く応答/秒, 256 VU）", "goodput (non-error resp/s, 256 VU)"))
    ax[i].set_title(title); ax[i].grid(alpha=.3); ax[i].legend(); ax[i].set_ylim(bottom=0)
fig.suptitle(L("スループットのスケーリング（3 回平均, エラーバー=標準偏差）", "Throughput scaling (mean of 3, error bar = stdev)"))
fig.tight_layout(); fig.savefig(f"{CH}/throughput_scaling.png"); plt.close(fig)

# 3. DB lag timeline: B steady (s1lat 2000 rps) and B with DB stop (s5)
def first(group, pat):
    c = [r for r in runs if r["group"] == group and re.search(pat, r["rid"])]
    return sorted(c, key=lambda r: r["rid"])[0] if c else None
fig, ax = plt.subplots(1, 2, figsize=(12, 4))
for i, (r, title) in enumerate([(first("s1lat", r"^B-r2-rate2000-rep1"), L("定常 2,000 RPS", "steady 2,000 RPS")), (first("s5", r"^B-.*rep1"), L("DB 停止 (20 秒→50 秒)", "DB stopped 20s→50s"))]):
    if not r or not os.path.exists(f"{r['dir']}/lag.csv"): continue
    df = pd.read_csv(f"{r['dir']}/lag.csv")
    ax[i].plot(df.sec, df.max_lag_ms / 1000, color=COL["B"], label=L("最大 lag", "max lag"))
    ax[i].plot(df.sec, df.avg_lag_ms / 1000, color="gray", label=L("平均 lag", "avg lag"))
    for e in r["events"]:
        ax[i].axvline(e["t"], color="k", ls=":", lw=1); ax[i].text(e["t"], ax[i].get_ylim()[1] * 0.9, e["event"].split(" ")[0] + (" up" if "1" in e["event"] or "ready" in e["event"] else ""), fontsize=7, rotation=90)
    ax[i].set_xlabel(L("予約発生時刻（負荷開始からの秒）", "sale time (s since load start)")); ax[i].set_ylabel(L("DB 反映までの遅れ (秒)", "DB write lag (s)"))
    ax[i].set_title(title); ax[i].grid(alpha=.3); ax[i].legend()
fig.suptitle(L("データポンプ経由の DB 書き込み遅延（B）", "DB write lag through the data pump (B)"))
fig.tight_layout(); fig.savefig(f"{CH}/db_lag_timeline.png"); plt.close(fig)

# 4. failure timelines
for g, fname, title in [("s4", "failure_timeline_kill.png", L("シナリオ4: インスタンス 1 台を kill -9", "Scenario 4: kill -9 one instance")),
                        ("s5", "failure_timeline_dbstop.png", L("シナリオ5: PostgreSQL 停止", "Scenario 5: PostgreSQL stopped")),
                        ("s2", "spike_timeline.png", L("シナリオ2: 発売開始スパイク", "Scenario 2: sale-start spike"))]:
    fig, ax = plt.subplots(2, 2, figsize=(12, 6), sharex=True)
    for j, s in enumerate("AB"):
        r = first(g, rf"^{s}-.*rep1")
        if not r: continue
        df = tl(r)
        if df is None: continue
        ax[0][j].plot(df.sec, df.ok, color="green", label=L("成功 201/s", "201/s"))
        ax[0][j].plot(df.sec, df.sold_out, color="orange", label=L("売切 409/s", "409/s"))
        ax[0][j].plot(df.sec, df.errors, color="red", label=L("エラー/s", "errors/s"))
        ax[1][j].plot(df.sec, df.p99_ms, color="purple", label="p99"); ax[1][j].plot(df.sec, df.p50_ms, color="gray", label="p50")
        ax[1][j].set_yscale("log")
        for e in r["events"]:
            for a_ in (ax[0][j], ax[1][j]): a_.axvline(e["t"], color="k", ls=":", lw=1)
        ax[0][j].set_title(LB[s]); ax[0][j].legend(fontsize=7); ax[1][j].legend(fontsize=7)
        ax[0][j].set_ylabel(L("リクエスト/秒", "req/s")); ax[1][j].set_ylabel("latency (ms)"); ax[1][j].set_xlabel(L("負荷開始からの秒", "s since start"))
        ax[0][j].grid(alpha=.3); ax[1][j].grid(alpha=.3)
    fig.suptitle(title + L("（rep1, 点線=障害イベント）", " (rep1, dotted = fault events)"))
    fig.tight_layout(); fig.savefig(f"{CH}/{fname}"); plt.close(fig)

# 5. CPU breakdown for scaling runs
rows = sorted([(a["system"], a["replicas"], a) for (g, k2), a in A.items() if g == "s1scale"])
if rows:
    fig, ax = plt.subplots(figsize=(8, 4))
    labels = [f"{s}×{n}" for s, n, _ in rows]
    app = [a["app_cpu"][0] or 0 for _, _, a in rows]; pg = [a["pg_cpu"][0] or 0 for _, _, a in rows]; inf = [a["infra_cpu"][0] or 0 for _, _, a in rows]
    ax.bar(labels, app, label=L("API / PU", "API / PU")); ax.bar(labels, pg, bottom=app, label="PostgreSQL")
    ax.bar(labels, inf, bottom=[x + y for x, y in zip(app, pg)], label="Redpanda + writer")
    ax2 = ax.twinx(); ax2.plot(labels, [a["cpu_ms_per_req"][0] for _, _, a in rows], "ko-", label=L("CPU ms / 予約", "CPU ms/req")); ax2.set_ylabel(L("CPU ms / リクエスト", "CPU ms per request"))
    ax.set_ylabel(L("平均 CPU (コア)", "mean CPU (cores)")); ax.legend(loc="upper left"); ax2.legend(loc="upper right")
    ax.set_title(L("スケーリング時の CPU 内訳（シナリオ1b）", "CPU breakdown, scenario 1b"))
    fig.tight_layout(); fig.savefig(f"{CH}/cpu_breakdown.png"); plt.close(fig)

print("runs", len(runs), "groups", len(A), "japanese font", JP)
