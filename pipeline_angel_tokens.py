"""
pipeline_angel_tokens.py: Angel One SmartAPI instrument tokens -> angel_tokens.json on R2.

The Live Scanner (twt_live.js) streams Angel One's WebSocket 2.0 with the person's own SmartAPI key. That feed
names instruments by Angel's own token (SBIN on NSE = "3045"), and Angel's scrip master has no ISIN, so this file
maps our symbols to those tokens:

  {
    "date": "2026-12-01",                      # IST day the file was built
    "nse": {"SBIN": "3045", ...},              # NSE cash: symbol (no -EQ / -BE suffix) -> token, exchangeType 1
    "nse_series": {"XYZ": "BE", ...},          # only the stocks whose NSE series is not EQ
    "bse": {"500112": "500112", ...},          # BSE cash: scrip code -> token, exchangeType 3
    "idx_nse": {"Nifty 50": "99926000", ...},  # NSE indices: Angel's index name -> token (exchangeType 1)
    "idx_bse": {"SENSEX": "99919000", ...}     # BSE indices (exchangeType 3)
  }

Source: Angel One's public scrip master (no login needed), rebuilt by Angel every morning.
Run once a day before the market opens (new listings, symbol changes).

Env: WORKER_URL, WORKER_TOKEN (the same Worker and secret pipeline.py uploads with).
Run: python pipeline_angel_tokens.py            (builds and uploads)
     python pipeline_angel_tokens.py --dry-run  (builds and prints counts, no upload)
"""
import asyncio
import json
import logging
import os
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

import httpx

SCRIP_MASTER_URL = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
OUT_FILE = "angel_tokens.json"
# NSE cash series we stream (EQ first: when a symbol is listed in more than one, EQ wins)
NSE_SERIES = ["EQ", "BE", "BZ", "SM", "ST"]
CHECKS = {"SBIN": "3045", "RELIANCE": "2885", "INFY": "1594"}   # known tokens: the build stops if these are wrong

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("angel_tokens")


def build(rows):
    nse, nse_rank, nse_series, bse, idx_nse, idx_bse = {}, {}, {}, {}, {}, {}
    for r in rows:
        seg = str(r.get("exch_seg") or "").upper()
        tok = str(r.get("token") or "").strip()
        sym = str(r.get("symbol") or "").strip()
        itype = str(r.get("instrumenttype") or "").strip().upper()
        if not tok or not sym:
            continue
        if itype == "AMXIDX":                                   # indices
            name = sym                                          # e.g. "Nifty 50" (the "name" field is short, e.g. "NIFTY")
            if seg == "NSE":
                idx_nse[name] = tok
            elif seg == "BSE":
                idx_bse[name] = tok
            continue
        if itype:                                               # futures / options / others: not needed
            continue
        if seg == "NSE" and "-" in sym:
            base, series = sym.rsplit("-", 1)
            series = series.upper()
            if series not in NSE_SERIES:
                continue
            rank = NSE_SERIES.index(series)
            base = base.upper()
            if base not in nse or rank < nse_rank[base]:
                nse[base], nse_rank[base] = tok, rank
                if series == "EQ":
                    nse_series.pop(base, None)
                else:
                    nse_series[base] = series
        elif seg == "BSE" and tok.isdigit():
            bse[tok] = tok                                      # BSE cash token = scrip code
    return {"nse": nse, "nse_series": nse_series, "bse": bse, "idx_nse": idx_nse, "idx_bse": idx_bse}


async def main(dry_run=False):
    async with httpx.AsyncClient(timeout=120, follow_redirects=True) as client:
        log.info("Downloading Angel One scrip master...")
        r = await client.get(SCRIP_MASTER_URL)
        r.raise_for_status()
        rows = r.json()
        log.info(f"  {len(rows):,} instruments")

        out = build(rows)
        bad = {s: (out["nse"].get(s), t) for s, t in CHECKS.items() if out["nse"].get(s) != t}
        if bad:
            raise SystemExit(f"Token check failed (got, expected): {bad}. The scrip master format may have changed; nothing uploaded.")
        if len(out["nse"]) < 1500:
            raise SystemExit(f"Only {len(out['nse'])} NSE stocks found; nothing uploaded.")

        out = {"date": datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%Y-%m-%d"), **out}
        log.info(f"  NSE stocks {len(out['nse']):,} (non-EQ series {len(out['nse_series']):,}) | BSE {len(out['bse']):,} | "
                 f"NSE indices {len(out['idx_nse'])} | BSE indices {len(out['idx_bse'])}")
        body = json.dumps(out, separators=(",", ":"))
        if dry_run:
            log.info(f"Dry run: {OUT_FILE} would be {len(body) / 1024:.0f} KB; not uploaded.")
            return

        worker_url = os.environ["WORKER_URL"].rstrip("/")
        headers = {"X-Secret-Token": os.environ["WORKER_TOKEN"]}

        async def r2_upload(c, filename, data):   # same Worker call as pipeline.py's r2_upload, with retries
            if isinstance(data, str):
                data = data.encode()
            last = None
            for attempt in range(4):
                try:
                    res = await c.post(f"{worker_url}?file={filename}", headers={**headers, "Content-Type": "application/json"}, content=data, timeout=90)
                    if res.status_code == 200:
                        log.info(f"  uploaded {filename} ({len(data) / 1024:.0f} KB)")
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
                                           extra_meta={"stock_count": len(out["nse"])})
        except ImportError:
            await r2_upload(client, OUT_FILE, body)


if __name__ == "__main__":
    asyncio.run(main(dry_run="--dry-run" in sys.argv))
