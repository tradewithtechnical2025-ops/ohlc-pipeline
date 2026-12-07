"""
backtest_deliv_ad.py: tests the accumulation / distribution rule on 2 years of NSE delivery data.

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

Data (R2, via the Worker): ohlc_1..8.json (stock OHLCV) and deliv_history.json (pipeline_deliv_history.py).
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
        # stable = same sign in both halves AND the full-period edge is unlikely to be luck (|t| ≥ 2)
        row["stable"] = bool(a is not None and b is not None and a * sgn > 0 and b * sgn > 0 and row["t10"] is not None and row["t10"] * sgn >= 2)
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
    return rows, {"stocks": S, "days": T, "from": cal[0], "to": cal[-1], "split": cal[half]}


def fmt(v, d=2):
    return "—" if v is None else f"{v:+.{d}f}"


def table(rows, meta):
    out = [f"### Delivery accumulation / distribution backtest",
           f"{meta['stocks']} stocks · {meta['days']} sessions ({meta['from']} → {meta['to']}) · halves split at {meta['split']}",
           "Excess = forward return minus the universe average for the same days, in %. Hit = share of signals that beat "
           "the universe (accumulation) or lagged it (distribution); compare it with the baseline rows, not with 50%. "
           "t = how far the 10D edge is from zero in noise units (one value per day); |t| ≥ 2 is needed for Stable. "
           "Stable = same direction in both halves and |t| ≥ 2.", "",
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
        print("Aligning…")
        cal, panel = build_panel(chunks, deliv)
        print(f"  {len(panel)} stocks with OHLC and delivery data, {len(cal)} common sessions")
        rows, meta = run(cal, panel)
        md = table(rows, meta)
        print("\n" + md + "\n")
        summ = os.environ.get("GITHUB_STEP_SUMMARY")
        if summ:
            with open(summ, "a", encoding="utf-8") as f:
                f.write(md + "\n")
        if "--no-upload" not in sys.argv:
            body = json.dumps({"v": 1, "built": datetime.now(IST).isoformat(timespec="seconds"), "meta": meta,
                               "settings": {"ks": KS, "ps": PS, "horizons": HORIZONS, "min_tv_cr": MIN_TV_CR, "min_price": MIN_PRICE,
                                            "cap": CAP, "cooldown": COOLDOWN}, "rows": rows})
            r = await client.post(f"{WORKER_URL}?file={OUT_FILE}", headers={**HEADERS, "Content-Type": "application/json"},
                                  content=body.encode(), timeout=120)
            print(f"{OUT_FILE}: HTTP {r.status_code}")


if __name__ == "__main__":
    asyncio.run(main())
