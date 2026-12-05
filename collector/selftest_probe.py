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
            program_status, program_body, _ = run_loop.get_bytes(run_loop.csv_url(base, probe_day, city))
            if program_status == 200:
                (args.out / f"program_{probe_day:%Y%m%d}_{track}.csv").write_bytes(program_body)
            rows = run_loop.official_result_rows(body, probe_day, track, probe_schedules)
            statuses = {}
            for r in rows:
                statuses[r["result_status"]] = statuses.get(r["result_status"], 0) + 1
            finishers = [r for r in rows if r.get("result_status") == "PARSED"]
            races = sorted({r["kosu_no"] for r in finishers})
            print(f"RESULT_PARSE track={track} status={'PARSED' if finishers else 'FORMAT_UNVERIFIED'} "
                  f"counts={statuses} races={races}")
            for race_no in sorted({r["kosu_no"] for r in rows}):
                top = sorted((r for r in rows if r["kosu_no"] == race_no and r.get("finish_order")),
                             key=lambda r: r["finish_order"])[:3]
                paid = next((r["combination"] for r in rows if r["kosu_no"] == race_no
                             and r.get("pool") == "ganyan"), None)
                print(f"  RACE {track}-{race_no} ganyan_paid={paid} top3=" +
                      ",".join(f"{r['finish_order']}:{r['at_no']}:{r['result_status']}" for r in top))
            break

    schedules = run_loop.load_program_for_keys(base, today, {(t, 0) for t in run_loop.HIPODROMES})
    window = run_loop.day_window(today, schedules)
    print(f"TODAY_PROGRAM date={today} races={len(schedules)}")
    for track in sorted({t for t, _ in schedules}):
        numbers = sorted(r for t, r in schedules if t == track)
        if numbers != list(range(1, max(numbers) + 1)):
            # Gap in parsed race numbers: show the raw race header lines of the official CSV.
            for city in run_loop.HIPODROMES[track]:
                status, body, _ = run_loop.get_bytes(run_loop.csv_url(base, today, city))
                if status != 200:
                    continue
                (args.out / f"program_{today:%Y%m%d}_{track}.csv").write_bytes(body)
                lines = body.decode("utf-8-sig", errors="replace").splitlines()
                for index, line in enumerate(lines):
                    if "kosu" in run_loop.normalize(line).lower() or "KOSU" in run_loop.normalize(line):
                        print(f"  GAP {track} parsed={numbers} RAW[{index}] {line[:160]}")
                        for follow in lines[index + 1:index + 3]:
                            print(f"      {follow[:160]}")
                break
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
