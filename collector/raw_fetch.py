from __future__ import annotations

"""Save the official daily program and result CSVs of given days, byte for byte, into the data checkout.

Same host allow-list, robots check and request spacing as the collector. A file already saved is kept.
"""

import argparse
import hashlib
import json
from datetime import date, datetime, timedelta
from pathlib import Path

import run_loop


def days(first: date, last: date) -> list[date]:
    return [first + timedelta(days=i) for i in range((last - first).days + 1)]


def raw_path(root: Path, day: date, track: str, kind: str) -> Path:
    return root / "ham" / day.isoformat() / f"{track}_{kind}.csv"


def fetch_day(base: str, root: Path, day: date) -> list[dict]:
    """Every track is tried; a track without a program file did not race that day."""
    log = []
    for track, cities in run_loop.HIPODROMES.items():
        for kind, folder in (("program", "GunlukYarisProgrami"), ("sonuc", "GunlukYarisSonuclari")):
            path = raw_path(root, day, track, kind)
            if path.is_file():
                continue
            if kind == "sonuc" and not raw_path(root, day, track, "program").is_file():
                continue
            for city in cities:
                url = run_loop.csv_url(base, day, city).replace("GunlukYarisProgrami", folder)
                status, body, _ = run_loop.with_network_retries("daily-csv", lambda: run_loop.get_bytes(url))
                if status == 404:
                    continue
                run_loop.require_http_ok(status, "daily-csv")
                if not body.strip():
                    continue
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(body)
                log.append({"day": day.isoformat(), "track": track, "kind": kind, "source_url": url, "bytes": len(body),
                            "sha256": hashlib.sha256(body).hexdigest(),
                            "fetched_at_tr": datetime.now(run_loop.TZ).isoformat(timespec="seconds")})
                break
    return log


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--from", dest="first", type=date.fromisoformat, required=True)
    parser.add_argument("--to", dest="last", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    base = run_loop.required_base("PROGRAM_CSV_BASE_URL")
    run_loop.ensure_robots_allowed(base)
    index = args.data_dir / "ham" / "dizin.jsonl"
    total = 0
    for day in days(args.first, args.last):
        entries = fetch_day(base, args.data_dir, day)
        if entries:
            index.parent.mkdir(parents=True, exist_ok=True)
            with index.open("a", encoding="utf-8", newline="\n") as out:
                for entry in entries:
                    out.write(json.dumps(entry, ensure_ascii=False) + "\n")
        total += len(entries)
        print(f"RAW day={day} files={len(entries)}", flush=True)
    print(f"RAW total={total}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
