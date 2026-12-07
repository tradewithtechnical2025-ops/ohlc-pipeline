"""
backtest_deliv_ad.py: tests the accumulation / distribution idea on 2 years of NSE delivery data (v2, three tests).

  Test A — single day: does one accumulation / distribution day predict the stock's next 5 / 10 / 20 sessions?
  Test B — build-up over days, per stock: the count of (accumulation − distribution) days, or the net delivered value,
           over the last 10 / 20 sessions. Stocks are ranked into fifths; does the top fifth beat the bottom fifth?
  Test C — groups (sectors, industries, market-cap buckets): does a group's net delivery flow over the last
           10 / 20 sessions line up with how the group does next (rank correlation across groups, top 3 − bottom 3)?
  B and C use non-overlapping dates (a new ranking every h sessions for an h-session look-ahead), so each period
  counts once.

Test A details:

Rule being tested (Raj Soni's):
  Accumulation day: delivery qty > k × SMA20(delivery qty)   AND   (close − low) ÷ (high − low) ≥ p
  Distribution day: delivery qty > k × SMA20(delivery qty)   AND   (high − close) ÷ (high − low) ≥ p
  k ∈ {1, 1.5, 2}, p ∈ {0.50, 0.60, 0.70, 0.75}  →  12 combinations, each for accumulation and distribution.
  SMA20 includes the day itself (same as TradingView's ta.sma on volume).

What is measured for every signal day:
  Forward return after 5, 10 and 20 sessions (from that day's close), minus the average forward return of all
  stocks in the test universe over the same days ("excess return"). Each return is capped at ±50% so one split or
  bad bar cannot swing an average. A stock's signal counts once in 5 sessions (repeats inside 5 sessions are skipped).
  Accumulation works if its excess return is positive; distribution works if it is negative.

Checks against luck / over-fitting:
  - Baselines: all stock-days, "high delivery only" (no close filter) and "strong close only" (no delivery filter).
  - The two years are split in half: a combination is only called stable when its edge has the same sign
    in both halves.

Universe: NSE stocks with a 20-day median traded value of at least ₹1 Cr and price ≥ ₹20 on the signal day.

Data (R2, via the Worker): ohlc_1..8.json (stock OHLCV), deliv_history.json (pipeline_deliv_history.py),
screener_feed.json (sector, industry, market cap). A past day's market cap = today's × that day's close ÷ today's.
Output: a table in the run log and in the GitHub job summary, and delivery_backtest.json on R2 (every number).
Env: WORKER_URL, WORKER_TOKEN.   Run: python backtest_deliv_ad.py   (--no-upload: don't write the JSON to R2)
"""
import asyncio
import json
import os
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

import httpx
import numpy as np

KS = [1.0, 1.5, 2.0]
PS = [0.50, 0.60, 0.70, 0.75]
HORIZONS = [5, 10, 20]
CHUNKS = 8
MIN_TV_CR = 1.0
MIN_PRICE = 20.0
CAP = 0.50
COOLDOWN = 5
TMIN = 3.0       # many rules are tested at once, so a single |t| ≥ 2 would turn up by luck (random data did); 3 is the bar
OUT_FILE = "delivery_backtest.json"
IST = ZoneInfo("Asia/Kolkata")

WORKER_URL = os.environ.get("WORKER_URL", "").rstrip("/")
HEADERS = {"X-Secret-Token": os.environ.get("WORKER_TOKEN", "")}


async def get(client, name):
    for attempt in range(4):
        try:
            r = await client.get(f"{WORKER_URL}/{name}", headers=HEADERS, timeout=180)
            if r.status_code == 200:
                print(f"  ↓ {name} ({len(r.content) / 1048576:.1f} MB)")
                return r.json()
            print(f"  {name}: HTTP {r.status_code}")
        except httpx.HTTPError as e:
            print(f"  {name}: {e.__class__.__name__}, retry {attempt + 1}")
        await asyncio.sleep(2 ** attempt)
    raise SystemExit(f"Could not download {name}")


def sma(x, n):
    """Trailing mean over n values incl. the current one; nan until n values exist or when any is missing."""
    out = np.full(len(x), np.nan)
    if len(x) < n:
        return out
    ok = ~np.isnan(x)
    xs = np.where(ok, x, 0.0)
    cs = np.concatenate([[0.0], np.cumsum(xs)])
    cn = np.concatenate([[0], np.cumsum(ok)])
    s = cs[n:] - cs[:-n]
    c = cn[n:] - cn[:-n]
    out[n - 1:] = np.where(c == n, s / n, np.nan)
    return out


def build_panel(chunks, deliv):
    """→ dates (common calendar) and per-stock aligned arrays."""
    ddates = deliv["dates"]
    dset = set(ddates)
    stocks = {}
    for ch in chunks:
        for sym, o in (ch.get("stocks") or {}).items():
            if sym not in deliv["q"] or not o.get("d"):
                continue
            d = [str(x)[:10] for x in o["d"]]
            order = np.argsort(d)
            d = [d[i] for i in order]
            arr = {k: np.array([np.nan if o[k][i] is None else float(o[k][i]) for i in order]) for k in ("h", "l", "c", "v") if k in o}
            if len(arr) < 4:
                continue
            stocks[sym] = (d, arr)
    cal = sorted({x for d, _ in stocks.values() for x in d if x in dset})
    idx = {x: i for i, x in enumerate(cal)}
    qpos = {x: i for i, x in enumerate(ddates)}
    T = len(cal)
    panel = {}
    for sym, (d, a) in stocks.items():
        H = np.full(T, np.nan); L = H.copy(); C = H.copy(); V = H.copy(); Q = H.copy()
        qs = deliv["q"][sym]
        for i, x in enumerate(d):
            j = idx.get(x)
            if j is None:
                continue
            H[j], L[j], C[j], V[j] = a["h"][i], a["l"][i], a["c"][i], a["v"][i]
            q = qs[qpos[x]]
            Q[j] = np.nan if q is None else float(q)
        if np.count_nonzero(~np.isnan(C)) < 60:
            continue
        panel[sym] = {"H": H, "L": L, "C": C, "V": V, "Q": Q}
    return cal, panel


def run(cal, panel):
    T = len(cal)
    syms = sorted(panel)
    S = len(syms)
    C = np.vstack([panel[s]["C"] for s in syms])
    H = np.vstack([panel[s]["H"] for s in syms])
    L = np.vstack([panel[s]["L"] for s in syms])
    V = np.vstack([panel[s]["V"] for s in syms])
    Q = np.vstack([panel[s]["Q"] for s in syms])
    tv = C * V / 1e7                                                  # traded value, ₹ Cr
    tvmed = np.full((S, T), np.nan)
    if T >= 20:
        with np.errstate(all="ignore"), __import__("warnings").catch_warnings():
            __import__("warnings").simplefilter("ignore")
            tvmed[:, 19:] = np.nanmedian(np.lib.stride_tricks.sliding_window_view(tv, 20, axis=1), axis=2)
    elig = (tvmed >= MIN_TV_CR) & (C >= MIN_PRICE)
    qsma = np.vstack([sma(row, 20) for row in Q])
    rng = H - L
    with np.errstate(invalid="ignore", divide="ignore"):
        cpos = np.where(rng > 0, (C - L) / rng, np.nan)              # 0 = closed at the low, 1 = at the high
        qrat = Q / qsma
    fwd = {}
    for h in HORIZONS:
        r = np.full((S, T), np.nan)
        with np.errstate(invalid="ignore", divide="ignore"):
            r[:, :T - h] = C[:, h:] / C[:, :T - h] - 1
        r = np.clip(r, -CAP, CAP)
        r[~elig] = np.nan
        mkt = np.nanmean(r, axis=0)
        fwd[h] = r - mkt[None, :]                                     # excess vs the universe that day
    half = T // 2

    def cooldown(mask):
        out = np.zeros_like(mask)
        for i in range(S):
            last = -10**9
            for t in np.flatnonzero(mask[i]):
                if t - last >= COOLDOWN:
                    out[i, t] = True
                    last = t
        return out

    def stats(mask, label, side):
        mask = mask & elig & ~np.isnan(fwd[HORIZONS[-1]])             # needs a full 20-session look-ahead
        mask = cooldown(mask)
        n = int(mask.sum())
        row = {"label": label, "side": side, "signals": n, "stocks": int(mask.any(axis=1).sum())}
        sgn = 1 if side == "acc" else -1
        for h in HORIZONS:
            x = fwd[h][mask]
            row[f"ex{h}"] = float(np.nanmean(x) * 100) if n else None
            row[f"hit{h}"] = float(np.nanmean(sgn * x > 0) * 100) if n else None
        x = fwd[10][mask]
        # t-stat of the 10D excess; signals overlap in time, so it is computed on daily averages (one value per day)
        dm = np.array([np.nanmean(fwd[10][:, t][mask[:, t]]) for t in np.flatnonzero(mask.any(axis=0))]) if n else np.array([])
        row["t10"] = float(np.nanmean(dm) / (np.nanstd(dm, ddof=1) / np.sqrt(len(dm)))) if len(dm) > 20 and np.nanstd(dm) > 0 else None
        for name, sl in (("h1", slice(0, half)), ("h2", slice(half, T))):
            m = np.zeros_like(mask); m[:, sl] = mask[:, sl]
            x = fwd[10][m]
            row[f"ex10_{name}"] = float(np.nanmean(x) * 100) if m.sum() else None
            row[f"n_{name}"] = int(m.sum())
        a, b = row["ex10_h1"], row["ex10_h2"]
        # stable = same sign in both halves AND the full-period edge is unlikely to be luck (|t| ≥ TMIN)
        row["stable"] = bool(a is not None and b is not None and a * sgn > 0 and b * sgn > 0 and row["t10"] is not None and row["t10"] * sgn >= TMIN)
        return row

    rows = []
    allm = elig & ~np.isnan(cpos)
    base = stats(allm, "All stock-days (baseline)", "acc")
    rows.append(base)
    for k in KS:
        rows.append(stats(allm & (qrat > k), f"High delivery only (k={k:g})", "acc"))
    for p in PS:
        rows.append(stats(allm & (cpos >= p), f"Strong close only (p={p:.0%})", "acc"))
    for side in ("acc", "dist"):
        for k in KS:
            for p in PS:
                cond = (qrat > k) & ((cpos >= p) if side == "acc" else ((1 - cpos) >= p))
                r = stats(allm & cond, f"{'Accumulation' if side == 'acc' else 'Distribution'} k={k:g} p={p:.0%}", side)
                r["k"], r["p"] = k, p
                rows.append(r)
    ctx = {"syms": syms, "C": C, "Q": Q, "V": V, "cpos": cpos, "qrat": qrat, "elig": elig, "fwd": fwd, "T": T, "half": half}
    return rows, {"stocks": S, "days": T, "from": cal[0], "to": cal[-1], "split": cal[half]}, ctx


def tstat(x):
    x = np.asarray([v for v in x if v is not None and np.isfinite(v)])
    if len(x) < 6 or np.std(x, ddof=1) == 0:
        return None
    return float(np.mean(x) / (np.std(x, ddof=1) / np.sqrt(len(x))))


def winsum(M, W):
    """Rolling sum over the last W sessions incl. today (nan-safe, nan until W sessions exist)."""
    S, T = M.shape
    z = np.where(np.isnan(M), 0.0, M)
    cs = np.concatenate([np.zeros((S, 1)), np.cumsum(z, axis=1)], axis=1)
    out = np.full((S, T), np.nan)
    if T >= W:
        out[:, W - 1:] = cs[:, W:] - cs[:, :-W]
    return out


def ranks(x):
    r = np.empty(len(x)); r[np.argsort(x, kind="mergesort")] = np.arange(len(x)); return r


def spearman(a, b):
    if len(a) < 5:
        return None
    ra, rb = ranks(a), ranks(b)
    if np.std(ra) == 0 or np.std(rb) == 0:
        return None
    return float(np.corrcoef(ra, rb)[0, 1])


def dates_for(T, start, h):
    """Non-overlapping ranking dates: every h sessions, each with a full h-session look-ahead."""
    return list(range(start, T - h, h))


def test_b(ctx):
    """Per stock: score over the last W sessions → fifths → forward excess return of each fifth."""
    C, Q, V, cpos, qrat, elig, fwd, T, half = (ctx[k] for k in ("C", "Q", "V", "cpos", "qrat", "elig", "fwd", "T", "half"))
    S = C.shape[0]
    prev = np.full_like(C, np.nan); prev[:, 1:] = C[:, :-1]
    with np.errstate(invalid="ignore"):
        up, dn = C > prev, C < prev
        sval = np.where(up, 1.0, np.where(dn, -1.0, 0.0)) * Q * C / 1e7      # signed delivered value, ₹ Cr
        tval = V * C / 1e7
    measures = []
    for W in (10, 20):
        for k in (1.0, 1.5, 2.0):
            for p in (0.5, 0.7):
                with np.errstate(invalid="ignore"):
                    A = ((qrat > k) & (cpos >= p)).astype(float); D = ((qrat > k) & ((1 - cpos) >= p)).astype(float)
                A[np.isnan(qrat) | np.isnan(cpos)] = np.nan; D[np.isnan(qrat) | np.isnan(cpos)] = np.nan
                measures.append((f"A − D days, last {W} (k={k:g}, p={p:.0%})", winsum(A, W) - winsum(D, W)))
        with np.errstate(invalid="ignore", divide="ignore"):
            measures.append((f"Net delivered value ÷ traded value, last {W}", winsum(sval, W) / winsum(tval, W)))
    rng = np.random.default_rng(7)
    jitter = rng.random(C.shape) * 1e-6                                         # breaks ties between equal counts
    rows = []
    for label, sc in measures:
        row = {"label": label}
        for h in (10, 20):
            spreads, qmeans, halves = [], [[] for _ in range(5)], {"h1": [], "h2": []}
            for t in dates_for(T, 40, h):
                ok = elig[:, t] & ~np.isnan(sc[:, t]) & ~np.isnan(fwd[h][:, t])
                if ok.sum() < 100:
                    continue
                x = sc[ok, t] + jitter[ok, t]; y = fwd[h][ok, t]
                q = np.minimum((ranks(x) / len(x) * 5).astype(int), 4)
                m = [float(np.mean(y[q == i])) for i in range(5)]
                for i in range(5):
                    qmeans[i].append(m[i])
                spreads.append(m[4] - m[0]); halves["h1" if t < half else "h2"].append(m[4] - m[0])
            row[f"q{h}"] = [float(np.mean(v) * 100) if v else None for v in qmeans]
            row[f"spread{h}"] = float(np.mean(spreads) * 100) if spreads else None
            row[f"t{h}"] = tstat(spreads)
            row[f"n{h}"] = len(spreads)
            row[f"h1_{h}"] = float(np.mean(halves["h1"]) * 100) if halves["h1"] else None
            row[f"h2_{h}"] = float(np.mean(halves["h2"]) * 100) if halves["h2"] else None
            a, b, tt = row[f"h1_{h}"], row[f"h2_{h}"], row[f"t{h}"]
            row[f"stable{h}"] = bool(a is not None and b is not None and tt is not None and a * b > 0 and abs(tt) >= TMIN)
        rows.append(row)
    return rows


def test_c(ctx, info):
    """Groups: net delivered value over the last W sessions ÷ group market cap vs the group's next h sessions."""
    syms, C, Q, cpos, qrat, elig, fwd, T, half = (ctx[k] for k in ("syms", "C", "Q", "cpos", "qrat", "elig", "fwd", "T", "half"))
    prev = np.full_like(C, np.nan); prev[:, 1:] = C[:, :-1]
    with np.errstate(invalid="ignore"):
        sval = np.where(C > prev, 1.0, np.where(C < prev, -1.0, 0.0)) * Q * C / 1e7
        A = ((qrat > 1.5) & (cpos >= 0.6)).astype(float); D = ((qrat > 1.5) & ((1 - cpos) >= 0.6)).astype(float)
    last = np.array([C[i, np.flatnonzero(~np.isnan(C[i]))[-1]] if np.any(~np.isnan(C[i])) else np.nan for i in range(len(syms))])
    mcap_now = np.array([info.get(s, {}).get("mcap") or np.nan for s in syms], dtype=float)
    with np.errstate(invalid="ignore", divide="ignore"):
        mcap_t = mcap_now[:, None] * C / last[:, None]                         # market cap on each day
    sector = [info.get(s, {}).get("sector") or "" for s in syms]
    industry = [info.get(s, {}).get("industry") or "" for s in syms]
    BK = [100000, 50000, 25000, 10000, 5000, 1000, 300, 100, 0]
    BL = [">1L", "50K–1L", "25K–50K", "10K–25K", "5K–10K", "1K–5K", "300–1K", "100–300", "<100"]
    out = []
    for gname in ("Sector", "Industry", "Market-cap bucket"):
        for W in (10, 20):
            fl = winsum(sval, W)
            ad = winsum(A, W) - winsum(D, W)
            for mname in ("Net delivered value ÷ group mcap", "Share of stocks with more A than D days"):
                row = {"label": f"{gname} · {mname} · last {W}"}
                for h in (10, 20):
                    ics, tops, halves = [], [], {"h1": [], "h2": []}
                    for t in dates_for(T, 40, h):
                        ok = elig[:, t] & ~np.isnan(fwd[h][:, t]) & ~np.isnan(mcap_t[:, t]) & ~np.isnan(fl[:, t])
                        if gname == "Market-cap bucket":
                            keys = np.array([next((BL[j] for j, lo in enumerate(BK) if m >= lo), "") if np.isfinite(m) else "" for m in mcap_t[:, t]])
                        else:
                            keys = np.array(sector if gname == "Sector" else industry)
                        gx, gy = [], []
                        for g in set(keys[ok]):
                            if not g:
                                continue
                            m = ok & (keys == g)
                            if m.sum() < 5:
                                continue
                            if mname.startswith("Net"):
                                gx.append(np.nansum(fl[m, t]) / np.nansum(mcap_t[m, t]))
                            else:
                                gx.append(float(np.mean(ad[m, t] > 0) - np.mean(ad[m, t] < 0)))
                            gy.append(float(np.mean(fwd[h][m, t])))
                        ic = spearman(np.array(gx), np.array(gy))
                        if ic is None:
                            continue
                        ics.append(ic)
                        o = np.argsort(gx)
                        tb = (np.mean(np.array(gy)[o[-3:]]) - np.mean(np.array(gy)[o[:3]])) * 100
                        tops.append(tb); halves["h1" if t < half else "h2"].append(ic)
                    row[f"ic{h}"] = float(np.mean(ics)) if ics else None
                    row[f"t{h}"] = tstat(ics)
                    row[f"pos{h}"] = float(np.mean(np.array(ics) > 0) * 100) if ics else None
                    row[f"tb{h}"] = float(np.mean(tops)) if tops else None
                    row[f"n{h}"] = len(ics)
                    row[f"h1_{h}"] = float(np.mean(halves["h1"])) if halves["h1"] else None
                    row[f"h2_{h}"] = float(np.mean(halves["h2"])) if halves["h2"] else None
                    a, b, tt = row[f"h1_{h}"], row[f"h2_{h}"], row[f"t{h}"]
                    row[f"stable{h}"] = bool(a is not None and b is not None and tt is not None and a * b > 0 and abs(tt) >= TMIN)
                out.append(row)
    return out


def table_b(rows):
    out = ["", "### Test B · build-up over days, per stock (fifths)",
           "Each period every stock is ranked on the score and split into fifths. Spread = top fifth − bottom fifth, "
           "forward excess return in %, averaged over non-overlapping periods. A working accumulation score has a "
           "positive spread; |t| ≥ 3 and the same sign in both halves = Stable.", "",
           "| Score | Q1 (low) 20D | Q3 20D | Q5 (high) 20D | Spread 10D | t | Spread 20D | t | 20D 1st half | 20D 2nd half | Stable 10D / 20D |",
           "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|:-:|"]
    for r in rows:
        q = r["q20"]
        out.append(f"| {r['label']} | {fmt(q[0])} | {fmt(q[2])} | {fmt(q[4])} | {fmt(r['spread10'])} | {fmt(r['t10'], 1)} | "
                   f"{fmt(r['spread20'])} | {fmt(r['t20'], 1)} | {fmt(r['h1_20'])} | {fmt(r['h2_20'])} | "
                   f"{'✓' if r['stable10'] else '·'} / {'✓' if r['stable20'] else '·'} |")
    if rows:
        out.append(f"\nPeriods: {rows[0]['n10']} (10D), {rows[0]['n20']} (20D).")
    return "\n".join(out)


def table_c(rows):
    out = ["", "### Test C · groups (sectors, industries, market-cap buckets)",
           "Each period groups (5+ stocks) are ranked on their delivery flow. IC = rank correlation between flow and the "
           "group's next forward excess return (+1 = perfect, 0 = none). Top 3 − Bottom 3 = return gap in %. "
           "A / D days use k 1.5 / p 60%. |t| ≥ 3 and the same sign in both halves = Stable.", "",
           "| Group · measure · window | IC 10D | t | IC 20D | t | % periods IC > 0 (20D) | Top 3 − Bottom 3 20D | IC 20D 1st half | 2nd half | Stable 10D / 20D |",
           "|---|---:|---:|---:|---:|---:|---:|---:|---:|:-:|"]
    for r in rows:
        pos = "—" if r["pos20"] is None else str(round(r["pos20"])) + "%"
        out.append(f"| {r['label']} | {fmt(r['ic10'], 3)} | {fmt(r['t10'], 1)} | {fmt(r['ic20'], 3)} | {fmt(r['t20'], 1)} | "
                   f"{pos} | "
                   f"{fmt(r['tb20'])} | {fmt(r['h1_20'], 3)} | {fmt(r['h2_20'], 3)} | "
                   f"{'✓' if r['stable10'] else '·'} / {'✓' if r['stable20'] else '·'} |")
    if rows:
        out.append(f"\nPeriods: {rows[0]['n10']} (10D), {rows[0]['n20']} (20D).")
    return "\n".join(out)


def fmt(v, d=2):
    return "—" if v is None else f"{v:+.{d}f}"


def table(rows, meta):
    out = [f"### Test A · single day (accumulation / distribution day → next sessions)",
           f"{meta['stocks']} stocks · {meta['days']} sessions ({meta['from']} → {meta['to']}) · halves split at {meta['split']}",
           "Excess = forward return minus the universe average for the same days, in %. Hit = share of signals that beat "
           "the universe (accumulation) or lagged it (distribution); compare it with the baseline rows, not with 50%. "
           "t = how far the 10D edge is from zero in noise units (one value per day); |t| ≥ 3 is needed for Stable (many rules are tested, so 2 is too easy to hit by luck). "
           "Stable = same direction in both halves and |t| ≥ 3.", "",
           "| Rule | Signals | Stocks | Excess 5D | Excess 10D | Excess 20D | Hit 10D | t (10D) | 10D 1st half | 10D 2nd half | Stable |",
           "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|:-:|"]
    for r in rows:
        hit = "—" if r["hit10"] is None else f"{r['hit10']:.1f}%"
        out.append(f"| {r['label']} | {r['signals']:,} | {r['stocks']:,} | {fmt(r['ex5'])} | {fmt(r['ex10'])} | {fmt(r['ex20'])} | "
                   f"{hit} | {fmt(r['t10'], 1)} | {fmt(r['ex10_h1'])} | {fmt(r['ex10_h2'])} | {'✓' if r['stable'] else ''} |")
    return "\n".join(out)


async def main():
    if not WORKER_URL:
        raise SystemExit("WORKER_URL not set")
    async with httpx.AsyncClient() as client:
        print("Downloading data…")
        deliv = await get(client, "deliv_history.json")
        chunks = await asyncio.gather(*[get(client, f"ohlc_{i + 1}.json") for i in range(CHUNKS)])
        feed = await get(client, "screener_feed.json")
        rows_f = feed if isinstance(feed, list) else (feed.get("stocks") or feed.get("data") or list(feed.values()) if isinstance(feed, dict) else [])
        info = {}
        for r in rows_f:
            if isinstance(r, dict) and (r.get("symbol") or r.get("stock")):
                try:
                    m = float(r.get("mcap")) if r.get("mcap") is not None else None
                except (TypeError, ValueError):
                    m = None
                info[str(r.get("symbol") or r.get("stock")).upper()] = {"sector": r.get("sector") or "", "industry": r.get("industry") or "", "mcap": m}
        print(f"  feed: {len(info)} stocks with sector / industry / mcap")
        print("Aligning…")
        cal, panel = build_panel(chunks, deliv)
        print(f"  {len(panel)} stocks with OHLC and delivery data, {len(cal)} common sessions")
        rows, meta, ctx = run(cal, panel)
        print("Test B…")
        rows_b = test_b(ctx)
        print("Test C…")
        rows_c = test_c(ctx, info)
        md = table(rows, meta) + "\n" + table_b(rows_b) + "\n" + table_c(rows_c)
        print("\n" + md + "\n")
        summ = os.environ.get("GITHUB_STEP_SUMMARY")
        if summ:
            with open(summ, "a", encoding="utf-8") as f:
                f.write(md + "\n")
        if "--no-upload" not in sys.argv:
            body = json.dumps({"v": 1, "built": datetime.now(IST).isoformat(timespec="seconds"), "meta": meta,
                               "settings": {"ks": KS, "ps": PS, "horizons": HORIZONS, "min_tv_cr": MIN_TV_CR, "min_price": MIN_PRICE,
                                            "cap": CAP, "cooldown": COOLDOWN}, "rows": rows, "test_b": rows_b, "test_c": rows_c})
            r = await client.post(f"{WORKER_URL}?file={OUT_FILE}", headers={**HEADERS, "Content-Type": "application/json"},
                                  content=body.encode(), timeout=120)
            print(f"{OUT_FILE}: HTTP {r.status_code}")


if __name__ == "__main__":
    asyncio.run(main())
