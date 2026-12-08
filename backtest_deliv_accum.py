"""
backtest_deliv_accum.py: looks for an "accumulation template" in delivery data — what the delivery numbers looked like
before the big, lasting moves of the last two years, and whether that look picks winners ahead of time.

The idea (Lalit): smart money buys over weeks, so the short delivery average (10 / 20 days) should rise over the long
one (50 days) before a real move; a one- or two-day algo spike should not look like that.

Part 1 — winners, looked at from the launch day:
  A "big winner" launch is a day t where, over the next 60 sessions, the stock gains at least WIN_PEAK (50%) at its best
  close AND still holds at least WIN_HOLD (30%) on session 60 (so a pump that gives it all back does not count).
  The launch is the day of each run of such days with the best 60-session peak (the base low right before the move);
  at most one launch per stock per 60 sessions.
  For every launch, the features below are read on day t; the same features are read on every eligible stock-day.
  For each feature and threshold: share of winner launches above it, share of all stock-days above it, and the lift
  (winner share ÷ all share). Lift well over 1 = the feature is common before big moves and rare otherwise.

Part 2 — rules, tested forward (does the template pick winners?):
  Each rule fires on a day; a stock's signal counts once in 20 sessions. For each rule: signals, the excess return
  (vs the average eligible stock that day) after 20 / 40 / 60 sessions, how often a signal became a big winner
  (as defined above) vs the base rate of all stock-days, the t-stat of the 40-session excess on daily averages,
  and the two halves of the period separately. A rule is "Stable" when both halves agree and |t| ≥ 3.

Features (Q = delivered qty, V = volume, DP = Q ÷ V; SMAs include the day itself):
  r10  = SMA10(Q) ÷ SMA50(Q)          r20  = SMA20(Q) ÷ SMA50(Q)
  dpr  = SMA20(DP) ÷ SMA50(DP)         (delivery % rising, not just volume)
  up10 = sessions of the last 10 where SMA10(Q) > SMA50(Q)   (a lasting build-up, not one spike)
  spk  = max single-day Q of the last 10 ÷ SMA50(Q)   (one huge day — the algo pattern)
  ma50 = close ÷ SMA50(close)          rng20 = 20-session high ÷ low − 1 (tight base when small)
  hi   = close ÷ highest close so far in the data (max 250 sessions)

Universe: 20-day median traded value ≥ ₹1 Cr and price ≥ ₹20 on the day. Returns capped at ±100% for averages.
Data (R2, via the Worker): ohlc_1..8.json, deliv_history.json. Output: the run log, the GitHub job summary and
delivery_accum_backtest.json on R2.   Env: WORKER_URL, WORKER_TOKEN.   Run: python backtest_deliv_accum.py [--no-upload]
"""
import asyncio
import json
import os
import sys
import warnings
from datetime import datetime

import httpx
import numpy as np

from zoneinfo import ZoneInfo

CHUNKS = 8
IST = ZoneInfo("Asia/Kolkata")
WORKER_URL = os.environ.get("WORKER_URL", "").rstrip("/")
HEADERS = {"X-Secret-Token": os.environ.get("WORKER_TOKEN", "")}

HORIZONS = [20, 40, 60]
WIN_N = 60            # look-ahead for a "big winner"
WIN_PEAK = 0.50       # best close within WIN_N sessions at least +50%...
WIN_HOLD = 0.30       # ...and the close on session WIN_N still at least +30%
MIN_TV_CR = 1.0
MIN_PRICE = 20.0
CAP = 1.0
COOLDOWN = 20
TMIN = 3.0
OUT_FILE = "delivery_accum_backtest.json"

FEATURES = [  # name, label, thresholds (share above each)
    ("r10", "SMA10 ÷ SMA50 delivery qty", [1.0, 1.2, 1.5, 2.0]),
    ("r20", "SMA20 ÷ SMA50 delivery qty", [1.0, 1.2, 1.5, 2.0]),
    ("dpr", "SMA20 ÷ SMA50 delivery %", [1.0, 1.1, 1.2]),
    ("up10", "days of last 10 with SMA10 > SMA50 (qty)", [5, 8, 10]),
    ("spk", "biggest delivery day of last 10 ÷ SMA50", [2, 3, 5]),
    ("ma50", "close ÷ SMA50 close", [1.0, 1.05, 1.15]),
    ("rng20", "20-session range (high ÷ low − 1)", [0.10, 0.15, 0.25]),
    ("hi", "close ÷ highest close (≤ 250 sessions)", [0.75, 0.85, 0.95]),
]


# data helpers (same as backtest_deliv_ad.py; copied so this script runs on its own)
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


def roll(M, n, fn):
    """Trailing window of n (incl. today) along axis 1; nan for the first n−1 sessions."""
    out = np.full(M.shape, np.nan)
    if M.shape[1] >= n:
        with np.errstate(all="ignore"), warnings.catch_warnings():
            warnings.simplefilter("ignore")
            out[:, n - 1:] = fn(np.lib.stride_tricks.sliding_window_view(M, n, axis=1), axis=2)
    return out


def fwd_window(M, n, fn):
    """fn over sessions t+1 … t+n; nan when the window runs past the data."""
    out = np.full(M.shape, np.nan)
    T = M.shape[1]
    if T > n:
        with np.errstate(all="ignore"), warnings.catch_warnings():
            warnings.simplefilter("ignore")
            out[:, :T - n] = fn(np.lib.stride_tricks.sliding_window_view(M[:, 1:], n, axis=1), axis=2)
    return out


def tstat(x):
    x = x[~np.isnan(x)]
    if len(x) < 20 or np.std(x) == 0:
        return None
    return float(np.mean(x) / (np.std(x, ddof=1) / np.sqrt(len(x))))


def features(C, H, L, V, Q):
    S, T = C.shape
    sm = lambda M, n: np.vstack([sma(r, n) for r in M])
    with np.errstate(all="ignore"):
        q10, q20, q50 = sm(Q, 10), sm(Q, 20), sm(Q, 50)
        dp = np.where(V > 0, Q / V, np.nan)
        f = {"r10": q10 / q50, "r20": q20 / q50, "dpr": sm(dp, 20) / sm(dp, 50)}
        above = np.where(np.isnan(q10) | np.isnan(q50), np.nan, (q10 > q50).astype(float))
        f["up10"] = roll(above, 10, np.sum)
        f["spk"] = roll(Q, 10, np.nanmax) / q50
        f["ma50"] = C / sm(C, 50)
        f["rng20"] = roll(H, 20, np.nanmax) / roll(L, 20, np.nanmin) - 1
        hh = np.full((S, T), np.nan)
        for t in range(T):
            hh[:, t] = np.nanmax(C[:, max(0, t - 249):t + 1], axis=1)
        f["hi"] = C / hh
    return f


def cooldown(mask, gap):
    out = np.zeros_like(mask)
    for i in np.flatnonzero(mask.any(axis=1)):
        last = -10**9
        for t in np.flatnonzero(mask[i]):
            if t - last >= gap:
                out[i, t] = True
                last = t
    return out


def run(cal, panel):
    syms = sorted(panel)
    C, H, L, V, Q = (np.vstack([panel[s][k] for s in syms]) for k in ("C", "H", "L", "V", "Q"))
    S, T = C.shape
    tvmed = roll(C * V / 1e7, 20, np.nanmedian)
    elig = (tvmed >= MIN_TV_CR) & (C >= MIN_PRICE)
    F = features(C, H, L, V, Q)
    with np.errstate(all="ignore"):
        peak = fwd_window(C, WIN_N, np.nanmax) / C - 1
        hold = np.full((S, T), np.nan)
        hold[:, :T - WIN_N] = C[:, WIN_N:] / C[:, :T - WIN_N] - 1
    known = elig & ~np.isnan(peak) & ~np.isnan(hold) & ~np.isnan(F["r10"])     # full look-ahead and 50 sessions of history
    winner = known & (peak >= WIN_PEAK) & (hold >= WIN_HOLD)
    # launch = in each run of winner days (gaps up to 5 sessions), the day with the best 60-session peak: the base low
    # right before the move; then at most one launch per stock per WIN_N sessions
    best = np.zeros_like(winner)
    for i in np.flatnonzero(winner.any(axis=1)):
        ts = np.flatnonzero(winner[i])
        groups = np.split(ts, np.flatnonzero(np.diff(ts) > 5) + 1)
        for g in groups:
            best[i, g[np.argmax(peak[i, g])]] = True
    launch = cooldown(best, WIN_N)
    fwd = {}
    for h in HORIZONS:
        r = np.full((S, T), np.nan)
        with np.errstate(all="ignore"):
            r[:, :T - h] = C[:, h:] / C[:, :T - h] - 1
        r = np.clip(r, -CAP, CAP)
        r[~elig] = np.nan
        fwd[h] = r - np.nanmean(r, axis=0)[None, :]
    meta = {"stocks": S, "sessions": T, "first": cal[0], "last": cal[-1], "known_days": int(known.sum()),
            "launches": int(launch.sum()), "launch_stocks": int(launch.any(axis=1).sum()),
            "winner_rate": float(winner.sum() / max(1, known.sum()) * 100)}

    # Part 1: winners vs everyone
    part1 = []
    for name, label, ths in FEATURES:
        x_all, x_win = F[name][known], F[name][launch]
        row = {"feature": name, "label": label,
               "median_win": float(np.nanmedian(x_win)) if x_win.size else None,
               "median_all": float(np.nanmedian(x_all)) if x_all.size else None, "th": []}
        for th in ths:
            pw = float(np.nanmean(x_win >= th) * 100) if x_win.size else None
            pa = float(np.nanmean(x_all >= th) * 100) if x_all.size else None
            row["th"].append({"th": th, "win": pw, "all": pa, "lift": (pw / pa) if pw is not None and pa else None})
        part1.append(row)
    # the same features 10 sessions before the launch (is the build-up early enough to act on?)
    early = np.zeros_like(launch)
    ii, tt = np.nonzero(launch)
    ok = tt >= 10
    early[ii[ok], tt[ok] - 10] = True
    for row in part1:
        x = F[row["feature"]][early]
        row["median_win_t10"] = float(np.nanmedian(x)) if x.size else None

    # Part 2: rules forward
    r10, r20, dpr, up10, spk, ma50, rng20 = (F[k] for k in ("r10", "r20", "dpr", "up10", "spk", "ma50", "rng20"))
    prev = lambda M: np.concatenate([np.full((S, 1), np.nan), M[:, :-1]], axis=1)
    with np.errstate(invalid="ignore"):
        cross10 = (r10 > 1) & (prev(r10) <= 1)
        cross20 = (r20 > 1) & (prev(r20) <= 1)
        trend = ma50 >= 1.0
        tight = rng20 <= 0.15
        nospike = spk < 3
        rules = [
            ("All stock-days (baseline)", np.ones((S, T), bool)),
            ("SMA10 crosses over SMA50 (delivery qty)", cross10),
            ("SMA20 crosses over SMA50 (delivery qty)", cross20),
            ("SMA20 > 1.2 × SMA50", r20 >= 1.2),
            ("SMA20 > 1.5 × SMA50", r20 >= 1.5),
            ("SMA10 > SMA50 on 8+ of last 10 days", up10 >= 8),
            ("SMA10 > SMA50 on 8+ of 10, no spike (max day < 3× SMA50)", (up10 >= 8) & nospike),
            ("SMA20 > 1.2 × SMA50 and delivery % rising", (r20 >= 1.2) & (dpr >= 1.1)),
            ("SMA20 crosses SMA50 + close > SMA50", cross20 & trend),
            ("SMA20 crosses SMA50 + close > SMA50 + tight 20d range", cross20 & trend & tight),
            ("SMA10 > SMA50 8+/10, no spike, close > SMA50, tight", (up10 >= 8) & nospike & trend & tight),
            ("SMA20 > 1.2 × SMA50, delivery % rising, close > SMA50, tight", (r20 >= 1.2) & (dpr >= 1.1) & trend & tight),
            ("Close > SMA50 + tight 20d range (no delivery rule)", trend & tight),
        ]
    half = T // 2
    part2 = []
    for label, m in rules:
        m = cooldown(m & known, COOLDOWN) if label != rules[0][0] else (m & known)
        n = int(m.sum())
        row = {"rule": label, "signals": n, "stocks": int(m.any(axis=1).sum())}
        for h in HORIZONS:
            row[f"ex{h}"] = float(np.nanmean(fwd[h][m]) * 100) if n else None
        row["win"] = float(np.mean(winner[m]) * 100) if n else None
        row["lift"] = row["win"] / meta["winner_rate"] if n and meta["winner_rate"] else None
        dm = np.array([np.nanmean(fwd[40][:, t][m[:, t]]) for t in np.flatnonzero(m.any(axis=0))]) if n else np.array([])
        row["t40"] = tstat(dm)
        for nm, sl in (("h1", slice(0, half)), ("h2", slice(half, T))):
            mm = np.zeros_like(m); mm[:, sl] = m[:, sl]
            row[f"ex40_{nm}"] = float(np.nanmean(fwd[40][mm]) * 100) if mm.sum() else None
            row[f"win_{nm}"] = float(np.mean(winner[mm]) * 100) if mm.sum() else None
        a, b = row["ex40_h1"], row["ex40_h2"]
        row["stable"] = bool(a is not None and b is not None and a > 0 and b > 0 and row["t40"] is not None and row["t40"] >= TMIN)
        part2.append(row)

    # winners list (for eyeballing charts): biggest launches with their features
    top = []
    for i, t in zip(*np.nonzero(launch)):
        top.append({"symbol": syms[i], "date": cal[t], "peak": round(float(peak[i, t]) * 100, 1), "hold": round(float(hold[i, t]) * 100, 1),
                    **{k: (None if np.isnan(F[k][i, t]) else round(float(F[k][i, t]), 3)) for k, _, _ in FEATURES}})
    top.sort(key=lambda x: -x["peak"])
    return part1, part2, top, meta


def fmt(v, d=2):
    return "–" if v is None else f"{v:.{d}f}"


def tables(part1, part2, top, meta):
    md = [f"## Accumulation template — delivery data ({meta['first']} → {meta['last']}, {meta['stocks']} stocks)\n",
          f"Big winner = best close in {WIN_N} sessions ≥ +{WIN_PEAK*100:.0f}% and still ≥ +{WIN_HOLD*100:.0f}% on session {WIN_N}. "
          f"**{meta['launches']} launches** in {meta['launch_stocks']} stocks; base rate {meta['winner_rate']:.2f}% of stock-days.\n",
          "### Part 1 — what winners looked like on the launch day (vs all stock-days)\n",
          "| Feature | Median winner (t) | Median winner (t−10) | Median all | Above threshold: winners / all / lift |", "|---|---|---|---|---|"]
    for r in part1:
        th = " · ".join(f"≥{x['th']}: {fmt(x['win'], 0)}% / {fmt(x['all'], 0)}% / **{fmt(x['lift'], 2)}×**" for x in r["th"])
        md.append(f"| {r['label']} | {fmt(r['median_win'])} | {fmt(r['median_win_t10'])} | {fmt(r['median_all'])} | {th} |")
    md += ["", "### Part 2 — rules tested forward (one signal per stock per 20 sessions)\n",
           "| Rule | Signals | Ex 20D % | Ex 40D % | Ex 60D % | Became big winner % | Lift | t (40D) | 40D half 1 / 2 | Stable |",
           "|---|---|---|---|---|---|---|---|---|---|"]
    for r in part2:
        md.append(f"| {r['rule']} | {r['signals']} | {fmt(r['ex20'])} | {fmt(r['ex40'])} | {fmt(r['ex60'])} | {fmt(r['win'])} | "
                  f"{fmt(r['lift'])}× | {fmt(r['t40'], 1)} | {fmt(r['ex40_h1'])} / {fmt(r['ex40_h2'])} | {'✅' if r['stable'] else '—'} |")
    md += ["", "### Biggest winner launches (check these charts)\n", "| Stock | Launch | Peak % | Held % | r10 | r20 | dpr | up10 | spk | ma50 | rng20 |",
           "|---|---|---|---|---|---|---|---|---|---|---|"]
    for x in top[:30]:
        md.append(f"| {x['symbol']} | {x['date']} | {x['peak']} | {x['hold']} | {fmt(x['r10'])} | {fmt(x['r20'])} | {fmt(x['dpr'])} | "
                  f"{fmt(x['up10'], 0)} | {fmt(x['spk'])} | {fmt(x['ma50'])} | {fmt(x['rng20'])} |")
    md.append("\nNot a recommendation — research output only.")
    return "\n".join(md)


async def main():
    if not WORKER_URL:
        raise SystemExit("WORKER_URL not set")
    async with httpx.AsyncClient() as client:
        print("Downloading data…")
        deliv = await get(client, "deliv_history.json")
        chunks = await asyncio.gather(*[get(client, f"ohlc_{i + 1}.json") for i in range(CHUNKS)])
        print("Aligning…")
        cal, panel = build_panel(chunks, deliv)
        print(f"  {len(panel)} stocks, {len(cal)} sessions")
        part1, part2, top, meta = run(cal, panel)
        md = tables(part1, part2, top, meta)
        print("\n" + md + "\n")
        summ = os.environ.get("GITHUB_STEP_SUMMARY")
        if summ:
            with open(summ, "a", encoding="utf-8") as f:
                f.write(md + "\n")
        if "--no-upload" not in sys.argv:
            body = json.dumps({"v": 1, "built": datetime.now(IST).isoformat(timespec="seconds"), "meta": meta,
                               "settings": {"win_n": WIN_N, "win_peak": WIN_PEAK, "win_hold": WIN_HOLD, "horizons": HORIZONS,
                                            "min_tv_cr": MIN_TV_CR, "min_price": MIN_PRICE, "cooldown": COOLDOWN},
                               "part1": part1, "part2": part2, "winners": top})
            r = await client.post(f"{WORKER_URL}?file={OUT_FILE}", headers={**HEADERS, "Content-Type": "application/json"},
                                  content=body.encode(), timeout=120)
            print(f"{OUT_FILE}: HTTP {r.status_code}")


if __name__ == "__main__":
    asyncio.run(main())
