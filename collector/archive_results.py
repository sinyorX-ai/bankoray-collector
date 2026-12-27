from __future__ import annotations

"""Save the official result CSVs of past race days, byte for byte (gzip), for research on pool payouts.

The days come from a list (gun,sehir). Same host allow-list and robots check as the collector, slower spacing.
A saved file is kept, so a stopped run continues where it was. A refusal (403, 429) ends the run at once.
"""

import argparse
import csv
import gzip
import hashlib
import json
from datetime import date, datetime
from pathlib import Path

import run_loop

SPACING_SECONDS = 2.5


def wanted(path: Path, year: str) -> list[tuple[date, str]]:
    with path.open(encoding="utf-8", newline="") as f:
        return [(date.fromisoformat(r["gun"]), r["sehir"]) for r in csv.DictReader(f) if r["gun"].startswith(year)]


def fetch(base: str, root: Path, day: date, track: str) -> dict | None:
    path = root / "odeme" / f"{day:%Y}" / f"{day.isoformat()}_{track}.csv.gz"
    if path.is_file():
        return None
    entry = {"gun": day.isoformat(), "sehir": track, "durum": "YOK"}
    for city in run_loop.HIPODROMES[track]:
        url = run_loop.csv_url(base, day, city).replace("GunlukYarisProgrami", "GunlukYarisSonuclari")
        status, body, _ = run_loop.with_network_retries("archive-csv", lambda: run_loop.get_bytes(url))
        if status == 404:
            continue
        if status in (403, 429):
            raise run_loop.CollectorError(f"HTTP_{status}:archive-csv")
        run_loop.require_http_ok(status, "archive-csv")
        if not body.strip():
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(gzip.compress(body, mtime=0))
        return {**entry, "durum": "TAMAM", "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest(),
                "alindi": datetime.now(run_loop.TZ).isoformat(timespec="seconds")}
    return entry


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--year", required=True)
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args()
    run_loop.MIN_REQUEST_INTERVAL_SECONDS = max(SPACING_SECONDS, run_loop.MIN_REQUEST_INTERVAL_SECONDS)
    base = run_loop.required_base("PROGRAM_CSV_BASE_URL")
    run_loop.ensure_robots_allowed(base)
    log = args.data_dir / "odeme" / "dizin.jsonl"
    log.parent.mkdir(parents=True, exist_ok=True)
    count = {"TAMAM": 0, "YOK": 0}
    for day, track in wanted(args.data_dir / "odeme" / "gunler.csv", args.year):
        entry = fetch(base, args.data_dir, day, track)
        if entry is None:
            continue
        with log.open("a", encoding="utf-8", newline="\n") as out:
            out.write(json.dumps(entry, ensure_ascii=False) + "\n")
        count[entry["durum"]] += 1
        if args.limit and sum(count.values()) >= args.limit:
            break
    print(f"ARSIV year={args.year} {count}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
