#!/usr/bin/env python3
"""Accumulate a dated SPY daily-close history from IEX HIST daily caches.

Each ``iex_hist_latest.json`` holds one trading day. This upserts that day's
regular-session close (last IEX trade before 16:00 ET; the official close when
IEX publishes one) into ``data/iex_spy_history.json`` so slow indicators such as
a 200-day average have a continuous public series. IEX venue data only: close
to, not identical with, the consolidated close.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SYMBOL = "SPY"
ATTRIBUTION = (
    "Data provided for free by IEX. By accessing or using IEX Historical Data, "
    "you agree to the IEX Historical Data Terms of Use."
)
TERMS_URL = "https://www.iex.io/legal/hist-data-terms"


def _iso(day: str) -> str:
    day = str(day)
    return f"{day[:4]}-{day[4:6]}-{day[6:8]}" if len(day) == 8 and day.isdigit() else day[:10]


def day_close(cache: dict[str, Any], symbol: str = SYMBOL) -> tuple[str, float] | None:
    if cache.get("source") != "iex_hist":
        raise ValueError("not an IEX HIST cache")
    row = (cache.get("symbols") or {}).get(symbol)
    if not row:
        return None
    meta = row.get("source_metadata") or {}
    bars = row.get("bars") or {}
    close = meta.get("regular_session_close") or (bars.get("Close") or [None])[-1]
    if not close or float(close) <= 0:
        return None
    return _iso(row.get("as_of_date") or cache.get("as_of_date")), round(float(close), 4)


def upsert(history: dict[str, Any], day: str, close: float) -> dict[str, Any]:
    series = dict(zip(history.get("dates") or [], history.get("closes") or []))
    series[day] = close
    dates = sorted(series)
    return {
        "schema_version": 1,
        "symbol": SYMBOL,
        "source": "iex_hist",
        "price_basis": "IEX venue regular-session close (unadjusted)",
        "attribution": ATTRIBUTION,
        "terms_url": TERMS_URL,
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "dates": dates,
        "closes": [series[d] for d in dates],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("caches", nargs="+", help="iex_hist_latest.json files")
    parser.add_argument("--history", default="data/iex_spy_history.json")
    args = parser.parse_args()
    path = Path(args.history)
    history = json.loads(path.read_text()) if path.exists() else {}
    added = 0
    for name in args.caches:
        found = day_close(json.loads(Path(name).read_text()))
        if found:
            history = upsert(history, *found)
            added += 1
    if not added:
        print("No SPY close found; history unchanged.")
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(history, indent=1) + "\n", encoding="utf-8")
    print(f"SPY history: {len(history['dates'])} closes through {history['dates'][-1]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
