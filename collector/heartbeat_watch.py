from __future__ import annotations

"""Heartbeat watchdog for the GHA collector.

Reads heartbeat/<TR date>.json from the private data repository (read-only, contents API)
and publishes an ntfy alert to the existing NTFY_TOPIC channel when the heartbeat is older
than 15 minutes, or missing, while the official-program collection window is open.
"""

import argparse
import json
import os
from datetime import date, datetime, timedelta
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

import live_analysis
import run_loop
from run_loop import TZ

STALE_SECONDS = 15 * 60
# The 10:00 TR cron needs a few minutes to start and push its first heartbeat.
MISSING_GRACE_AFTER_HOUR = (10, 30)
DATA_REPO = "sinyorX-ai/bankoray-data"


def parse_tr(raw: object) -> datetime | None:
    if not raw:
        return None
    try:
        value = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except ValueError:
        return None
    return (value if value.tzinfo else value.replace(tzinfo=TZ)).astimezone(TZ)


def evaluate(heartbeat: dict | None, now: datetime,
             window: tuple[datetime, datetime] | None) -> tuple[str, str]:
    """Return (state, detail); ALERT_* states trigger a notification."""
    if heartbeat:
        start = parse_tr(heartbeat.get("window_start_tr")) or (window[0] if window else None)
        end = parse_tr(heartbeat.get("window_end_tr")) or (window[1] if window else None)
        if end and now >= end:
            return "OK_WINDOW_ENDED", f"window_end_tr={end.isoformat()}"
        if heartbeat.get("end_reason") == "BEFORE_DAILY_START" and start and now >= start:
            # A run that came at night and left is not a day done: from 9 to 14 December this hid six empty days.
            return "ALERT_NOT_STARTED", f"only a night run; window_start_tr={start.isoformat()}"
        if heartbeat.get("end_reason") in run_loop.DONE_REASONS:
            return "OK_DAY_DONE", f"end_reason={heartbeat.get('end_reason')}"
        updated = parse_tr(heartbeat.get("updated_at_tr"))
        if updated is None:
            return "ALERT_STALE", "updated_at_tr missing"
        age = (now - updated).total_seconds()
        if age > STALE_SECONDS:
            return ("ALERT_STALE", f"age_min={age / 60:.1f} status={heartbeat.get('status')} "
                    f"end_reason={heartbeat.get('end_reason')} run_id={heartbeat.get('run_id')} "
                    f"window_start_tr={start.isoformat() if start else 'YOK'}")
        return "OK_FRESH", f"age_min={age / 60:.1f} status={heartbeat.get('status')}"
    if window is None:
        return "OK_NO_PROGRAM", "no official program for today"
    if now >= window[1]:
        return "OK_WINDOW_ENDED", f"window_end_tr={window[1].isoformat()}"
    grace = now.replace(hour=MISSING_GRACE_AFTER_HOUR[0], minute=MISSING_GRACE_AFTER_HOUR[1],
                        second=0, microsecond=0)
    if now < grace:
        return "OK_BEFORE_DAILY_START", f"grace_until_tr={grace.isoformat()}"
    return "ALERT_MISSING", f"no heartbeat; window_start_tr={window[0].isoformat()}"


def fetch_heartbeat(token: str, target: date) -> dict | None:
    path = quote(f"heartbeat/{target.isoformat()}.json")
    request = Request(f"https://api.github.com/repos/{DATA_REPO}/contents/{path}?ref=main",
                      headers={"Authorization": f"Bearer {token}",
                               "Accept": "application/vnd.github.raw+json",
                               "User-Agent": run_loop.USER_AGENT})
    try:
        with urlopen(request, timeout=20) as response:
            value = json.loads(response.read().decode("utf-8-sig"))
    except HTTPError as exc:
        if exc.code == 404:
            return None
        raise
    if not isinstance(value, dict) or value.get("date") != target.isoformat():
        return None
    return value


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="evaluate and print, never notify")
    args = parser.parse_args()
    now = datetime.now(TZ)
    target = now.date()
    token = os.environ.get("DATA_REPO_TOKEN", "").strip()
    if not token:
        print("WATCH result=CONFIG_MISSING detail=DATA_REPO_TOKEN")
        return 1
    try:
        heartbeat = fetch_heartbeat(token, target)
    except (HTTPError, URLError, OSError, ValueError) as exc:
        print(f"WATCH result=HEARTBEAT_READ_FAILED error={type(exc).__name__}")
        heartbeat = None
    window = None
    if heartbeat is None and (now.hour, now.minute) < MISSING_GRACE_AFTER_HOUR:
        print(f"WATCH TR={now.isoformat(timespec='seconds')} result=OK_BEFORE_DAILY_START")
        return 0
    if not heartbeat or not heartbeat.get("window_end_tr"):
        base = run_loop.required_base("PROGRAM_CSV_BASE_URL")
        run_loop.ensure_robots_allowed(base)
        schedules = run_loop.load_program_for_keys(base, target, {(t, 0) for t in run_loop.HIPODROMES})
        window = run_loop.day_window(target, schedules)
    state, detail = evaluate(heartbeat, now, window)
    print(f"WATCH TR={now.isoformat(timespec='seconds')} result={state} {detail}")
    if not state.startswith("ALERT_"):
        return 0
    topic = os.environ.get("NTFY_TOPIC", "").strip()
    if args.dry_run or not topic:
        print(f"NTFY result=SKIPPED reason={'DRY_RUN' if args.dry_run else 'NTFY_TOPIC_MISSING'}")
        return 0
    label = "bugün toplama başlamadı" if state in ("ALERT_MISSING", "ALERT_NOT_STARTED") else "heartbeat 15 dk+ eski"
    live_analysis.ntfy_publish(topic, f"COLLECTOR UYARI | {target.isoformat()} | {label} | {detail}")
    print("NTFY result=SENT")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
