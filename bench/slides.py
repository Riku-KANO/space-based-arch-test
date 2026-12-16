#!/usr/bin/env python3
"""16:9 slide charts (large fonts, Japanese labels) from per-second data already produced by run.py.
usage: RES_DIR=... OUT_DIR=... slides.py"""
import glob, json, os, re
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.font_manager as fm
import pandas as pd

RES = os.environ.get("RES_DIR", "/workspace/sba-ticket/results")
OUT = os.environ.get("OUT_DIR", "/workspace/sba-ticket/results/charts/slides")
os.makedirs(OUT, exist_ok=True)
for cand in ["Noto Sans CJK JP", "Noto Serif CJK JP"]:
    if any(cand in x.name for x in fm.fontManager.ttflist):
        plt.rcParams["font.family"] = cand; break
plt.rcParams.update({"font.size": 18, "axes.titlesize": 22, "axes.labelsize": 18, "legend.fontsize": 15, "figure.dpi": 100,
                     "xtick.labelsize": 15, "ytick.labelsize": 15, "lines.linewidth": 2.4})
COL = {"A": "#d1495b", "B": "#00798c"}
NAME = {"A": "A: PostgreSQL 行ロック", "B": "B: SBA (Hazelcast PU)"}
made = []

def run(group, system, rep=1):
    c = sorted(glob.glob(f"{RES}/v2/{group}/{system}-*-rep{rep}/result.json")) or sorted(glob.glob(f"{RES}/{group}/{system}-*-rep{rep}/result.json"))
    if not c: return None
    r = json.load(open(c[0])); r["dir"] = os.path.dirname(c[0]); return r

def tl(r):
    p = f"{r['dir']}/timeline.csv"
    if not os.path.exists(p): return None
    df = pd.read_csv(p)
    df = df[(df.sec >= 0) & (df.sec <= r["load_seconds"] + 1)]
    df["total"] = df.ok + df.sold_out + df.errors
    df["err_pct"] = 100 * df.errors / df.total.where(df.total > 0, 1)
    return df

def ev_t(r, prefix):
    return [e["t"] for e in r["events"] if e["event"].startswith(prefix)]

def save(fig, name, desc):
    fig.savefig(f"{OUT}/{name}", dpi=100); plt.close(fig); made.append((name, desc))

def timeseries(group, fname, title, shade=None, marks=(), backlog=False, sold_label=True):
    ra, rb = run(group, "A"), run(group, "B")
    if not ra or not rb: return
    da, db = tl(ra), tl(rb)
    if da is None or db is None: return
    n = 4 if backlog else 3
    fig, ax = plt.subplots(n, 1, figsize=(16, 9), sharex=True, gridspec_kw={"hspace": 0.12})
    for s, r, d in (("A", ra, da), ("B", rb, db)):
        ax[0].plot(d.sec, d.ok, color=COL[s], label=f"{NAME[s]} 予約成功 201/s")
        if sold_label and d.sold_out.sum() > 0:
            ax[0].plot(d.sec, d.sold_out, color=COL[s], ls="--", lw=1.6, label=f"{s}: 売切 409/s")
        ax[1].plot(d.sec, d.p99_ms, color=COL[s], label=f"{s} p99")
        ax[1].plot(d.sec, d.p50_ms, color=COL[s], ls=":", label=f"{s} p50")
        ax[2].plot(d.sec, d.err_pct, color=COL[s], label=f"{s} エラー率")
    ax[0].set_ylabel("件/秒"); ax[1].set_ylabel("ms (対数)"); ax[1].set_yscale("log"); ax[2].set_ylabel("エラー %"); ax[2].set_ylim(-3, 103)
    if backlog:
        lag, per = f"{rb['dir']}/lag.csv", f"{rb['dir']}/persist.csv"
        if os.path.exists(lag) and os.path.exists(per):
            c = pd.read_csv(lag).set_index("sec")["rows"]; p = pd.read_csv(per).set_index("sec")["persisted"]
            idx = range(0, int(max(c.index.max(), p.index.max())) + 1)
            bl = c.reindex(idx, fill_value=0).cumsum() - p.reindex(idx, fill_value=0).cumsum()
            ax[3].fill_between(list(idx), bl.values, color=COL["B"], alpha=.35)
            ax[3].plot(list(idx), bl.values, color=COL["B"], label="B: DB 未反映の予約件数（ポンプ滞留）")
            ax[3].set_ylabel("滞留件数"); ax[3].legend(loc="upper right")
            ax[3].set_xlim(0, max(idx))
    for a in ax:
        a.grid(alpha=.3)
        if shade:
            for r_, c_ in ((rb, "#999999"),):
                s0, s1 = shade(r_)
                if s0 is not None: a.axvspan(s0, s1, color=c_, alpha=.18)
        for (r_, pfx, lab) in marks:
            for t in ev_t(r_, pfx): a.axvline(t, color="k", ls="--", lw=1.4)
    if shade:
        s0, s1 = shade(rb)
        if s0 is not None: ax[0].text(s0 + 0.5, ax[0].get_ylim()[1] * 0.80, "DB 停止中", fontsize=16)
    for (r_, pfx, lab) in marks:
        for t in ev_t(r_, pfx)[:1]: ax[0].text(t + 0.4, ax[0].get_ylim()[1] * 0.80, lab, fontsize=16)
    ax[0].legend(loc="upper right", ncol=2); ax[1].legend(loc="upper right", ncol=4); ax[2].legend(loc="upper right")
    ax[-1].set_xlabel("負荷開始からの経過秒")
    fig.suptitle(title, fontsize=24, y=0.98)
    fig.subplots_adjust(left=0.08, right=0.98, top=0.92, bottom=0.08)
    save(fig, fname, f"{title}（{ra['rid']} と {rb['rid']}）")

timeseries("s2", "ts_spike.png", "シナリオ2: 発売開始スパイク（0→4,000 RPS / 2 秒, 10 公演 × 3,000 席）")
timeseries("s4", "ts_kill.png", "シナリオ4: 負荷中にインスタンスを 1 台 kill -9（1,000 RPS）",
           marks=[(run("s4", "A") or {"events": []}, "kill", "kill -9")], sold_label=False)
def dbwin(r):
    a = ev_t(r, "pg scaled to 0"); b = ev_t(r, "pg ready")
    return (a[0] if a else None, b[0] if b else None)
timeseries("s5", "ts_dbstop.png", "シナリオ5: PostgreSQL 停止（灰色 = DB 停止〜復帰, 1,000 RPS）", shade=dbwin, backlog=True, sold_label=False)

# ---- A during the DB stop: ghost sales (committed after the client already gave up)
def ghost_chart():
    ra = run("s5", "A")
    if not ra or not os.path.exists(f"{ra['dir']}/dbrows.csv"): return
    d = tl(ra); db = pd.read_csv(f"{ra['dir']}/dbrows.csv"); db = db[(db.sec >= 0) & (db.sec <= ra["load_seconds"] + 30)]
    fig, ax = plt.subplots(2, 1, figsize=(16, 9), sharex=True)
    s0, s1 = dbwin(ra)
    ax[0].plot(d.sec, d.ok, color="green", label="クライアントが見た 201/s")
    ax[0].plot(d.sec, d.errors, color="red", label="クライアントが見たエラー/s（5 秒タイムアウト）")
    ax[1].bar(db.sec, db.rows, color=COL["A"], label="DB に実際にコミットされた予約/秒")
    ax[1].plot(d.sec, d.ok, color="green", lw=1.5, label="クライアントが見た 201/s")
    for a in ax:
        a.axvspan(s0, s1, color="#999999", alpha=.18); a.grid(alpha=.3); a.legend(loc="upper right")
    ax[0].set_ylabel("件/秒"); ax[1].set_ylabel("件/秒"); ax[1].set_xlabel("負荷開始からの経過秒")
    ax[0].text(s0 + .5, ax[0].get_ylim()[1] * .85, "DB 停止中", fontsize=16)
    ghost = max(0, -ra["lost_qty"])
    fig.suptitle(f"A の DB 停止: タイムアウトしたリクエストが復帰後にコミット（ghost {ghost:,} 席分）", fontsize=22)
    fig.subplots_adjust(left=0.08, right=0.98, top=0.92, bottom=0.08)
    save(fig, "ts_dbstop_A_ghost.png", f"A の DB 停止中に待たされたリクエストが復帰後にコミットされる様子（{ra['rid']}）")
ghost_chart()

# ---- resource charts: CPU / memory per pod over time
def resources(r):
    df = pd.read_csv(f"{r['dir']}/resources.csv")
    df["sec"] = df.t - r["t0"]
    df = df[(df.sec >= -2) & (df.sec <= r["load_seconds"] + 5)]
    return df

def short(n):
    m = re.match(r"(api-a|pu|pg|redpanda|writer|router)-[a-z0-9]+-([a-z0-9]+)$", n)
    return f"{m.group(1)}-{m.group(2)[-4:]}" if m else n

def res_chart(group, pat_a, pat_b, fname, title):
    ra, rb = run(group, "A"), run(group, "B")
    if pat_a: ra = next((json.load(open(f)) | {"dir": os.path.dirname(f)} for f in sorted(glob.glob(f"{RES}/v2/{group}/{pat_a}/result.json")) + sorted(glob.glob(f"{RES}/{group}/{pat_a}/result.json"))), None)
    if pat_b: rb = next((json.load(open(f)) | {"dir": os.path.dirname(f)} for f in sorted(glob.glob(f"{RES}/v2/{group}/{pat_b}/result.json")) + sorted(glob.glob(f"{RES}/{group}/{pat_b}/result.json"))), None)
    if not ra or not rb: return
    fig, ax = plt.subplots(2, 2, figsize=(16, 9), sharex="col")
    for j, (s, r) in enumerate((("A", ra), ("B", rb))):
        df = resources(r)
        for name, g in df.groupby("name"):
            if name.startswith("_") or not re.match(r"(api-a|pu|pg)", name): continue
            comp = name.split("-")[0]
            color = {"pg": "#6c4f9e", "pu": COL["B"], "api": COL["A"]}[comp]
            ax[0][j].plot(g.sec, g.cpu_cores, color=color, alpha=.85, lw=2, label=short(name))
            ax[1][j].plot(g.sec, g.mem_mb, color=color, alpha=.85, lw=2, label=short(name))
        for e in r["events"]:
            for a in (ax[0][j], ax[1][j]): a.axvline(e["t"], color="k", ls="--", lw=1.2)
        ax[0][j].set_title(f"{NAME[s]}  ({r['rid']})", fontsize=18)
        ax[0][j].set_ylabel("CPU (コア)"); ax[1][j].set_ylabel("メモリ (MiB)"); ax[1][j].set_xlabel("負荷開始からの経過秒")
        ax[0][j].axhline(1.0, color="gray", ls=":", lw=1.2); ax[0][j].text(0.5, 2.62, "点線 = API/PU Pod の CPU 上限 1 コア（PG の上限は 2）", fontsize=12, color="gray")
        ax[0][j].legend(fontsize=12, ncol=2, loc="upper right"); ax[0][j].grid(alpha=.3); ax[1][j].grid(alpha=.3)
        ax[0][j].set_ylim(0, 2.8)
    fig.suptitle(title, fontsize=24)
    fig.subplots_adjust(left=0.07, right=0.98, top=0.88, bottom=0.08, hspace=0.12, wspace=0.18)
    save(fig, fname, f"{title}（{ra['rid']} と {rb['rid']}）")

res_chart("s1scale", "A-r4-vus256-rep1", "B-r4-vus256-rep1", "res_scale_r4.png", "Pod ごとの CPU / メモリ: 4 レプリカ・最大負荷（256 VU）")
res_chart("s3", "A-r4-hot90-vus256-rep1", "B-r4-hot90-vus256-rep1", "res_hotkey_r4.png", "Pod ごとの CPU / メモリ: ホットキー（90% が 1 公演, 4 レプリカ）")
res_chart("s5", None, None, "res_dbstop.png", "Pod ごとの CPU / メモリ: PostgreSQL 停止シナリオ")
res_chart("s4", None, None, "res_kill.png", "Pod ごとの CPU / メモリ: インスタンス kill シナリオ")

json.dump(made, open(f"{OUT}/.made_charts.json", "w"), ensure_ascii=False, indent=1)
print("\n".join(n for n, _ in made))
