from __future__ import annotations

"""Read-only probe for the self-test workflow.

Fetches the official medya-cdn program and result CSVs (same allowlisted hosts and robots
rules as the collector), stores the raw files for fixtures, reports the result parser outcome
and prints today's collection window and chain plan. Never touches the data repository.
"""

import argparse
import os
from datetime import datetime, timedelta
from pathlib import Path

import run_loop
from run_loop import TZ


def chain_plan(window_start: datetime, window_end: datetime, first_start: datetime) -> list[tuple[datetime, datetime]]:
    """Link intervals when the first link starts at first_start and each link runs MAX_RUNTIME."""
    links = []
    start = first_start
    while start < window_end and len(links) <= run_loop.MAX_DAILY_CHAIN_LINKS:
        end = min(start + timedelta(seconds=run_loop.MAX_RUNTIME_SECONDS), window_end)
        links.append((start, end))
        start = end
    return links


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    base = run_loop.required_base("PROGRAM_CSV_BASE_URL")
    run_loop.ensure_robots_allowed(base)
    today = datetime.now(TZ).date()
    raw_date = (os.environ.get("PROBE_DATE") or "").strip()
    probe_day = datetime.strptime(raw_date, "%Y-%m-%d").date() if raw_date else today - timedelta(days=1)

    probe_schedules = run_loop.load_program_for_keys(base, probe_day, {(t, 0) for t in run_loop.HIPODROMES})
    tracks = sorted({track for track, _ in probe_schedules})
    print(f"PROBE_PROGRAM date={probe_day} races={len(probe_schedules)} tracks={','.join(tracks) or 'YOK'}")
    for track in tracks:
        for city in run_loop.HIPODROMES[track]:
            url = run_loop.csv_url(base, probe_day, city).replace("GunlukYarisProgrami", "GunlukYarisSonuclari")
            status, body, _ = run_loop.get_bytes(url)
            if status == 404:
                continue
            print(f"RESULT_CSV_HTTP track={track} city={city} http={status} bytes={len(body)}")
            if status != 200:
                break
            path = args.out / f"result_{probe_day:%Y%m%d}_{track}.csv"
            path.write_bytes(body)
            rows = run_loop.official_result_rows(body, probe_day, track)
            finishers = [r for r in rows if r.get("result_status") == "PARSED"]
            payouts = [r for r in rows if r.get("result_status") == "PAYOUT"]
            races = sorted({r["kosu_no"] for r in finishers})
            print(f"RESULT_PARSE track={track} status={'PARSED' if finishers else 'FORMAT_UNVERIFIED'} "
                  f"finish_rows={len(finishers)} payout_rows={len(payouts)} races={races}")
            for r in finishers[:3]:
                print(f"  SAMPLE {r}")
            try:
                text = body.decode("utf-8-sig")
            except UnicodeDecodeError:
                text = body.decode("cp1254")
            for index, line in enumerate(text.splitlines()[:40]):
                print(f"  RAW[{index:02d}] {line}")
            break

    schedules = run_loop.load_program_for_keys(base, today, {(t, 0) for t in run_loop.HIPODROMES})
    window = run_loop.day_window(today, schedules)
    print(f"TODAY_PROGRAM date={today} races={len(schedules)}")
    for (track, race_no), item in sorted(schedules.items(), key=lambda kv: (kv[1].get('post_time') or '', kv[0])):
        print(f"  {track}-{race_no} post_time_tr={item.get('post_time')}")
    if window:
        print(f"TODAY_WINDOW start_tr={window[0].isoformat()} end_tr={window[1].isoformat()}")
        cron_start = datetime.combine(today, datetime.min.time(), TZ).replace(hour=10)
        for depth, (start, end) in enumerate(chain_plan(window[0], window[1], cron_start)):
            print(f"  PLAN link={depth} start_tr={start:%H:%M} end_tr={end:%H:%M}")
    else:
        print("TODAY_WINDOW none (no official program)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
