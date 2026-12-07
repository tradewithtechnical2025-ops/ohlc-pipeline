"""
pipeline_deliv_history.py: NSE delivery quantity history -> deliv_history.json on R2.

Why: the Money Flow (Delivery) panel and the accumulation / distribution backtest need a long delivery history
(20-day delivery-volume average + 1-2 years of signals). nse_deliv_hist.json holds only about one month and is
left exactly as it is; this script builds a separate, longer file.

Output (deliv_history.json):
  {
    "v": 1,
    "updated": "2026-12-07T19:20:00+05:30",
    "dates": ["2024-12-09", ..., "2026-12-07"],        # trading days, oldest first
    "q": {"RELIANCE": [5123456, 4987654, null, ...]}   # delivered quantity (shares) per date, null = no data
  }
Delivery % for a day = q ÷ that day's traded volume (volume is already in the OHLC chunks).

Source: NSE's daily "sec_bhavdata_full_DDMMYYYY.csv" (columns SYMBOL, SERIES, ..., TTL_TRD_QNTY, DELIV_QTY, DELIV_PER).
Series kept: EQ, BE, BZ, SM, ST (EQ wins when a symbol has more than one).

Incremental: downloads the current deliv_history.json from R2, fetches only the trading days it is missing inside
the window (default 2 years), drops days older than the window and uploads. The first run backfills the whole window
(about 500 files, several minutes); later runs add one day.

Env: WORKER_URL, WORKER_TOKEN (the same Worker and secret pipeline.py uses).
Run: python pipeline_deliv_history.py                 (update and upload)
     python pipeline_deliv_history.py --days 365      (window in calendar days, default 730)
     python pipeline_deliv_history.py --max 50        (fetch at most 50 missing days this run)
     python pipeline_deliv_history.py --dry-run       (build and print counts, no upload)
"""
import asyncio
import csv
import io
import json
import logging
import os
import random
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

OUT_FILE = "deliv_history.json"
URLS = [   # NSE archive mirrors, tried in order
    "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{d}.csv",
    "https://archives.nseindia.com/products/content/sec_bhavdata_full_{d}.csv",
]
SERIES = ["EQ", "BE", "BZ", "SM", "ST"]
NSE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept": "text/csv,text/plain,*/*",
    "Referer": "https://www.nseindia.com/",
}
CONCURRENCY = 3
MIN_SYMBOLS = 1000          # a day with fewer rows than this is treated as bad and not stored
IST = ZoneInfo("Asia/Kolkata")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("deliv_history")

HERE = Path(__file__).parent
try:
    NSE_HOLIDAYS = set(json.loads((HERE / "nse_holidays.json").read_text()))
except Exception:
    NSE_HOLIDAYS = set()


def arg(name, default):
    a = sys.argv[1:]
    for i, x in enumerate(a):
        if x == name and i + 1 < len(a):
            return a[i + 1]
        if x.startswith(name + "="):
            return x.split("=", 1)[1]
    return default


def num(v):
    try:
        v = str(v).strip().replace(",", "")
        if not v or v == "-":
            return None
        return int(float(v))
    except ValueError:
        return None


def parse_csv(text, want_iso):
    """sec_bhavdata_full CSV -> {SYMBOL: delivered qty}, or "stale" when the file is for another day.
    Headers and values carry leading spaces. BE / BZ / SM / ST rows show '-' for delivery (every trade is
    delivered), so their traded quantity is used."""
    rows = csv.reader(io.StringIO(text.lstrip("\ufeff")))
    head = [h.strip().upper() for h in next(rows, [])]
    if "SYMBOL" not in head or "DELIV_QTY" not in head:
        return None
    i_sym, i_ser, i_q = head.index("SYMBOL"), head.index("SERIES"), head.index("DELIV_QTY")
    i_t = head.index("TTL_TRD_QNTY") if "TTL_TRD_QNTY" in head else None
    i_d = head.index("DATE1") if "DATE1" in head else None
    out, rank, checked = {}, {}, False
    for r in rows:
        if len(r) <= i_q:
            continue
        if i_d is not None and not checked:          # NSE has served a file stamped with another day
            checked = True
            try:
                if datetime.strptime(r[i_d].strip(), "%d-%b-%Y").date().isoformat() != want_iso:
                    return "stale"
            except ValueError:
                pass
        sym, ser = r[i_sym].strip().upper(), r[i_ser].strip().upper()
        if ser not in SERIES:
            continue
        q = num(r[i_q])
        if q is None and ser != "EQ" and i_t is not None:
            q = num(r[i_t])
        if q is None:
            continue
        k = SERIES.index(ser)
        if sym not in out or k < rank[sym]:
            out[sym], rank[sym] = q, k
    return out


async def fetch_day(client, sem, d):
    """-> (iso date, {sym: qty}) | (iso date, None) for no file (holiday) | raises when NSE refuses us."""
    tag = d.strftime("%d%m%Y")
    async with sem:
        last = None
        for url in URLS:
            for attempt in range(3):
                try:
                    r = await client.get(url.format(d=tag), headers=NSE_HEADERS, timeout=40)
                    if r.status_code == 404:
                        last = "404"
                        break                                  # try the other mirror, then call it a holiday
                    if r.status_code in (401, 403):
                        raise RuntimeError(f"{d.isoformat()}: HTTP {r.status_code} (blocked)")
                    if r.status_code == 200:
                        data = parse_csv(r.content.decode("utf-8-sig", "replace"), d.isoformat())
                        if data == "stale":
                            return d.isoformat(), None         # a file for another day: treat as no file
                        if data is None:
                            last = "not a delivery CSV"
                            break
                        await asyncio.sleep(0.4 + random.random() * 0.4)   # be polite to NSE
                        return d.isoformat(), data
                    last = f"HTTP {r.status_code}"
                except httpx.HTTPError as e:
                    last = e.__class__.__name__
                await asyncio.sleep(2 * (attempt + 1))
        if last in ("404", "HTTP 502", "HTTP 503", "HTTP 504"):
            # NSE often answers 503 instead of 404 for a day with no file (holiday not in our list)
            if last != "404":
                log.info(f"  {d.isoformat()}: {last} after retries, skipped (retried next run)")
            return d.isoformat(), None
        raise RuntimeError(f"{d.isoformat()}: {last}")


async def main():
    dry = "--dry-run" in sys.argv
    window = int(arg("--days", 730))
    max_new = int(arg("--max", 800))
    today = datetime.now(IST).date()
    start = today - timedelta(days=window)

    worker_url = os.environ.get("WORKER_URL", "").rstrip("/")
    headers = {"X-Secret-Token": os.environ.get("WORKER_TOKEN", "")}

    async with httpx.AsyncClient(follow_redirects=True) as client:
        # current file on R2
        old = {"dates": [], "q": {}}
        if worker_url:
            try:
                r = await client.get(f"{worker_url}/{OUT_FILE}", headers=headers, timeout=120)
                if r.status_code == 200:
                    old = r.json()
                    log.info(f"Current {OUT_FILE}: {len(old.get('dates', []))} days, {len(old.get('q', {}))} symbols")
                elif r.status_code == 404:
                    log.info(f"{OUT_FILE} not on R2 yet: full backfill of {window} days")
                else:
                    raise SystemExit(f"Could not read {OUT_FILE} (HTTP {r.status_code}); nothing changed.")
            except httpx.HTTPError as e:
                raise SystemExit(f"Could not read {OUT_FILE} ({e}); nothing changed.")

        # day -> {sym: qty} from the old file
        days = {}
        for i, d in enumerate(old.get("dates", [])):
            days[d] = {}
        for sym, arr in (old.get("q") or {}).items():
            for d, q in zip(old.get("dates", []), arr):
                if q is not None:
                    days[d][sym] = q

        # weekdays in the window that are missing (newest first, so a capped run still gets the latest days)
        want, d = [], today
        while d >= start:
            iso = d.isoformat()
            if d.weekday() < 5 and iso not in NSE_HOLIDAYS and iso not in days:
                want.append(d)
            d -= timedelta(days=1)
        if not want:
            log.info("Nothing missing.")
        want = want[:max_new]
        log.info(f"Fetching {len(want)} day(s): {want[-1].isoformat() if want else '-'} → {want[0].isoformat() if want else '-'}")

        sem = asyncio.Semaphore(CONCURRENCY)
        got = await asyncio.gather(*[fetch_day(client, sem, x) for x in want], return_exceptions=True)
        added = holidays = 0
        errors = []
        for res in got:
            if isinstance(res, Exception):
                errors.append(str(res))
                continue
            iso, data = res
            if data is None:
                holidays += 1
            elif len(data) < MIN_SYMBOLS:
                errors.append(f"{iso}: only {len(data)} rows")
            else:
                days[iso] = data
                added += 1
        log.info(f"Added {added} day(s), {holidays} holiday(s)/no file, {len(errors)} error(s)")
        for e in errors[:15]:
            log.warning(f"  {e}")
        if want and len(errors) > max(5, len(want) * 0.3):
            raise SystemExit("Too many download errors (NSE may be blocking); nothing uploaded. Re-run later.")

        # trim to the window and build the columnar file
        dates = sorted(x for x in days if x >= start.isoformat())
        if not dates:
            raise SystemExit("No delivery data at all; nothing uploaded.")
        syms = sorted({s for x in dates for s in days[x]})
        q = {s: [days[x].get(s) for x in dates] for s in syms}
        latest = days[dates[-1]]
        if "RELIANCE" not in latest or len(latest) < MIN_SYMBOLS:
            raise SystemExit(f"Latest day {dates[-1]} looks wrong ({len(latest)} rows); nothing uploaded.")
        out = {"v": 1, "updated": datetime.now(IST).isoformat(timespec="seconds"), "dates": dates, "q": q}
        body = json.dumps(out, separators=(",", ":"))
        log.info(f"{OUT_FILE}: {len(dates)} days ({dates[0]} → {dates[-1]}), {len(syms)} symbols, {len(body) / 1048576:.1f} MB")

        if dry or not worker_url:
            log.info("Dry run / no WORKER_URL: not uploaded.")
            return
        if added == 0 and len(dates) == len(old.get("dates", [])):
            log.info("No change; not uploaded.")
            return

        async def r2_upload(c, filename, data):   # same Worker call as pipeline.py's r2_upload, with retries
            if isinstance(data, str):
                data = data.encode()
            last = None
            for attempt in range(4):
                try:
                    res = await c.post(f"{worker_url}?file={filename}", headers={**headers, "Content-Type": "application/json"}, content=data, timeout=300)
                    if res.status_code == 200:
                        log.info(f"  uploaded {filename} ({len(data) / 1048576:.1f} MB)")
                        return
                    last = RuntimeError(f"HTTP {res.status_code}")
                except httpx.RequestError as e:
                    last = e
                log.warning(f"  upload {filename} failed ({last}), retry {attempt + 1}")
                await asyncio.sleep(2 ** attempt)
            raise last

        try:   # with a manifest entry, so the site's cache_manager sees the new copy
            from r2_manifest import upload_str_with_manifest
            await upload_str_with_manifest(client, r2_upload, OUT_FILE, body, schema_v=1,
                                           extra_meta={"days": len(dates), "symbols": len(syms)})
        except ImportError:
            await r2_upload(client, OUT_FILE, body)


if __name__ == "__main__":
    asyncio.run(main())
