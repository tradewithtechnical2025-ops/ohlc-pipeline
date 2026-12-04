"""
us_ohlc_chunks.py
Packs every US stock's daily candles into 8 chunk files, in the same shape as the NSE
ohlc_1..8.json files, so the screener's US mode can load all US charts at once (RS 1M/3M/6M/12M,
ADR, grid charts and the other columns worked out in the browser all read this store).

Reads (from R2):  us_screener_feed.json (symbol list), us_ohlc_<SYMBOL>.json (one per stock)
Writes (to R2):   us_ohlc_part_1.json … us_ohlc_part_8.json
                    -> {updated, chunk, total, stocks: {SYM: {d:[...], o:[...], h, l, c, v}}}

Run after pipeline_us.py in the same GitHub Action (same secrets):
  python us_ohlc_chunks.py

Env vars: WORKER_URL, WORKER_TOKEN
Nothing in pipeline_us.py changes; if this script fails, the US screener just has no charts / RS 1M-12M.
"""

import os
import sys
import json
import asyncio
import logging
from datetime import datetime, timezone

import httpx

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)s  %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)

WORKER_URL     = os.environ["WORKER_URL"].rstrip("/")
WORKER_HEADERS = {"X-Secret-Token": os.environ["WORKER_TOKEN"]}

CHUNKS      = 8
MAX_BARS    = 780      # ~3 years of sessions, same depth as the NSE store
CONCURRENCY = 20
RETRY       = 5


async def r2_download(client, filename):
    url = f"{WORKER_URL}/{filename}"
    last = None
    for attempt in range(RETRY):
        try:
            r = await client.get(url, headers=WORKER_HEADERS, timeout=90)
        except httpx.RequestError as e:
            last = e
            await asyncio.sleep(2 ** attempt)
            continue
        if r.status_code == 404:
            return None
        if r.status_code == 200:
            return r.json()
        last = RuntimeError(f"HTTP {r.status_code}")
        await asyncio.sleep(2 ** attempt)
    raise last


async def r2_upload(client, filename, data):
    body = json.dumps(data, separators=(",", ":")).encode()
    url = f"{WORKER_URL}?file={filename}"
    last = None
    for attempt in range(RETRY):
        try:
            r = await client.post(url, headers={**WORKER_HEADERS, "Content-Type": "application/json"}, content=body, timeout=180)
        except httpx.RequestError as e:
            last = e
            await asyncio.sleep(2 ** attempt)
            continue
        if r.status_code == 200:
            return len(body)
        last = RuntimeError(f"HTTP {r.status_code}")
        await asyncio.sleep(2 ** attempt)
    raise last


def r2_filename(symbol):
    return f"us_ohlc_{symbol.replace('.', '_')}.json"


def pack(bars):
    """[{date,o,h,l,c,v}] -> {d,o,h,l,c,v} column arrays (last MAX_BARS sessions, valid candles only)."""
    out = {"d": [], "o": [], "h": [], "l": [], "c": [], "v": []}
    good = [b for b in bars or [] if b.get("date") and all(isinstance(b.get(k), (int, float)) and b.get(k) > 0 for k in ("o", "h", "l", "c"))]
    good.sort(key=lambda b: b["date"])
    for b in good[-MAX_BARS:]:
        out["d"].append(b["date"])
        out["o"].append(b["o"]); out["h"].append(b["h"]); out["l"].append(b["l"]); out["c"].append(b["c"])
        v = b.get("v")
        out["v"].append(int(v) if isinstance(v, (int, float)) and v == v else 0)
    return out


async def main():
    async with httpx.AsyncClient() as client:
        feed = await r2_download(client, "us_screener_feed.json")
        symbols = sorted({r["symbol"] for r in (feed or {}).get("stocks", []) if r.get("symbol")})
        if not symbols:
            log.error("us_screener_feed.json has no symbols — nothing to pack")
            sys.exit(1)
        log.info(f"Packing {len(symbols)} US symbols into {CHUNKS} chunks")

        store, failed, done = {}, [], [0]
        sem = asyncio.Semaphore(CONCURRENCY)

        async def get(sym):
            async with sem:
                try:
                    j = await r2_download(client, r2_filename(sym))
                    p = pack((j or {}).get("bars"))
                    if p["d"]:
                        store[sym] = p
                    else:
                        failed.append(sym)
                except Exception as e:
                    log.warning(f"  {sym}: {e}")
                    failed.append(sym)
                done[0] += 1
                if done[0] % 250 == 0:
                    log.info(f"  read {done[0]}/{len(symbols)}")

        await asyncio.gather(*(get(s) for s in symbols))

        # A symbol that failed today keeps its candles from the previous chunk files.
        if failed:
            prev = {}
            for i in range(CHUNKS):
                try:
                    old = await r2_download(client, f"us_ohlc_part_{i + 1}.json")
                    prev.update((old or {}).get("stocks", {}))
                except Exception:
                    pass
            kept = [s for s in failed if s in prev]
            for s in kept:
                store[s] = prev[s]
            log.info(f"  {len(failed)} symbols failed to read; {len(kept)} kept from the previous chunks")

        names = sorted(store)
        if len(names) < len(symbols) * 0.8:
            log.error(f"Only {len(names)}/{len(symbols)} symbols have candles — not overwriting the chunks")
            sys.exit(1)

        size = (len(names) + CHUNKS - 1) // CHUNKS
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        total = 0
        for i in range(CHUNKS):
            part = names[i * size:(i + 1) * size]
            n = await r2_upload(client, f"us_ohlc_part_{i + 1}.json",
                                {"updated": today, "chunk": i + 1, "total": CHUNKS, "stocks": {s: store[s] for s in part}})
            total += n
            log.info(f"  us_ohlc_part_{i + 1}.json: {len(part)} symbols, {n / 1e6:.1f} MB")
        log.info(f"Done: {len(names)} symbols, {total / 1e6:.1f} MB in {CHUNKS} chunks")


if __name__ == "__main__":
    asyncio.run(main())
