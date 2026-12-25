from __future__ import annotations

"""Close the days a late or missing run left open, and say so when a gap stays.

GitHub delays scheduled runs by hours, so nothing here depends on one run being on time: every run looks at the
last LOOKBACK days, compares the official program with what is stored and fetches only what is missing. The first
run that starts, whenever it starts, closes every gap that can be closed.

Results are published by the source for good, so they can be fetched later; each late row says "backfilled": true
and carries the real time it was read. Market prices exist only at their moment: a missed one is counted as
missing and is never estimated, interpolated or copied from the closing price.
"""

import argparse
import hashlib
import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path

import live_analysis
import raw_fetch
import run_loop

LOOKBACK = 21
STATUS = Path("durum") / "eksikler.json"


def result_path(root: Path, day: date) -> Path:
    return root / f"{day:%Y}" / f"{day:%m}" / f"{day:%d}_sonuc.jsonl"


def programs(root: Path, day: date) -> dict:
    races: dict = {}
    for path in sorted((root / "ham" / day.isoformat()).glob("*_program.csv")):
        track, found = run_loop.parse_program_csv(path.read_bytes(), day.isoformat())
        if track:
            races.update(found)
    return races


def latest_rows(path: Path) -> dict:
    """The newest reading of each race: a corrected file is appended after the first one, never over it."""
    newest: dict = {}
    for row in live_analysis.read_jsonl(path):
        if row.get("csv_sha256") and row.get("kosu_no") and row.get("result_status") != "PAYOUT":
            key = (row["hipodrom_key"], row["kosu_no"])
            reading = (row["csv_sha256"], bool(row.get("backfilled")))
            if key not in newest or newest[key][0] != reading:
                newest[key] = (reading, [])
            newest[key][1].append(row)
    return {key: rows for key, (_, rows) in newest.items()}


def audit(root: Path, day: date) -> dict:
    """What the official program declares against what is stored. Nothing is assumed about a horse not accounted for."""
    declared, stored = programs(root, day), latest_rows(result_path(root, day))
    out = {"races": len(declared), "runners": sum(len(r["at_nos"]) for r in declared.values()), "finishers": 0,
           "non_runners": 0, "untimed": 0, "dead_heats": 0, "missing_results": [], "old_reading": [],
           "unaccounted": [], "duplicates": []}
    for (track, no), race in sorted(declared.items()):
        rows = stored.get((track, no), [])
        finishers = [r for r in rows if r.get("finish_order") is not None]
        out["finishers"] += len(finishers)
        out["non_runners"] += sum(r["result_status"] == "NON_RUNNER" for r in rows)
        out["untimed"] += sum(bool(r.get("untimed")) for r in finishers)
        out["dead_heats"] += any(r.get("dead_heat") for r in finishers)
        numbers = [r.get("at_no") for r in rows if r.get("at_no") is not None]
        if len(numbers) != len(set(numbers)):
            out["duplicates"].append(f"{track}-{no}")
        if not any(r.get("finish_order") == 1 and r["result_status"] == "PARSED" for r in finishers):
            out["missing_results"].append(f"{track}-{no}")
        elif not any("untimed" in r for r in finishers):
            # Read before dead heats and non-runners were kept: a second reading is added next to it.
            out["old_reading"].append(f"{track}-{no}")
        elif left := sorted(race["at_nos"] - {r.get("at_no") for r in rows}):
            out["unaccounted"].append(f"{track}-{no}: {left}")
    seen = {(r.get("hipodrom_key"), r.get("kosu_no")) for r in live_analysis.read_jsonl(run_loop.date_paths(root, day)[0])
            if r.get("bucket")}
    out["races_without_market"] = sorted(f"{t}-{n}" for t, n in declared if (t, n) not in seen)
    return out


def fill_day(base: str, root: Path, day: date, now: datetime) -> int:
    """Append the official results of the races still open; rows already stored stay as they are."""
    state = audit(root, day)
    open_races = {tuple(x.rsplit("-", 1)) for x in state["missing_results"] + state["old_reading"]}
    if not open_races:
        return 0
    declared, written, path = programs(root, day), 0, result_path(root, day)
    for track in sorted({t for t, _ in open_races}):
        raw = raw_fetch.raw_path(root, day, track, "sonuc")
        if not raw.is_file():
            continue
        body = raw.read_bytes()
        url = next((e["source_url"] for e in live_analysis.read_jsonl(root / "ham" / "dizin.jsonl")
                    if (e["day"], e["track"], e["kind"]) == (day.isoformat(), track, "sonuc")), None)
        rows = [r for r in run_loop.official_result_rows(body, day, track, declared)
                if (track, str(r["kosu_no"])) in open_races]
        if not any(r["result_status"] == "PARSED" for r in rows):
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8", newline="\n") as out:
            for row in rows:
                row.update(date=day.isoformat(), hipodrom_key=track, source="MEDYA_CDN_CSV", source_url=url,
                           csv_sha256=hashlib.sha256(body).hexdigest(), observed_at_tr=now.isoformat(), backfilled=True)
                out.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
        written += len(rows)
    return written


def alarms(report: dict, today: date) -> list[str]:
    """One line per problem that a reader has to know; closed days say nothing."""
    out = []
    for day, x in sorted(report.items()):
        if x["missing_results"]:
            out.append(f"{day}: {len(x['missing_results'])} koşunun sonucu yok ({', '.join(x['missing_results'][:4])})")
        if x["unaccounted"]:
            out.append(f"{day}: {len(x['unaccounted'])} koşuda akıbeti bilinmeyen at var")
        if x.get("duplicates"):
            out.append(f"{day}: {len(x['duplicates'])} koşuda aynı at iki kez yazılmış")
        if x["races_without_market"]:
            out.append(f"{day}: {len(x['races_without_market'])}/{x['races']} koşunun piyasa kaydı yok, geri alınamaz")
    return out


def run(base: str, root: Path, first: date, last: date, now: datetime, fetch=raw_fetch.fetch_day) -> tuple[dict, int]:
    status_file, days, added = root / STATUS, {}, 0
    before = json.loads(status_file.read_text(encoding="utf-8")) if status_file.is_file() else {"days": {}}
    for day in raw_fetch.days(first, last):
        known = before["days"].get(day.isoformat())
        if known and not any(known[k] for k in ("missing_results", "old_reading", "unaccounted")):
            days[day.isoformat()] = known
            continue
        # A result file read while the day was still running is empty or partial: it is read again until it is whole.
        for track in {x.rsplit("-", 1)[0] for x in audit(root, day)["missing_results"]}:
            raw_fetch.raw_path(root, day, track, "sonuc").unlink(missing_ok=True)
        entries = fetch(base, root, day)
        if entries:
            index = root / "ham" / "dizin.jsonl"
            index.parent.mkdir(parents=True, exist_ok=True)
            with index.open("a", encoding="utf-8", newline="\n") as out:
                out.writelines(json.dumps(e, ensure_ascii=False) + "\n" for e in entries)
        added += fill_day(base, root, day, now)
        days[day.isoformat()] = audit(root, day)
    kept = {k: v for k, v in before["days"].items() if k not in days}
    told = set(before.get("told", []))
    lines = alarms(days, now.date())
    status_file.parent.mkdir(parents=True, exist_ok=True)
    after = {"days": {**kept, **days}, "open": lines, "told": sorted(told | set(lines))}
    # Nothing new, nothing written: an idle check must not push into the collector's way.
    if {k: before.get(k) for k in after} != after:
        status_file.write_text(json.dumps({"checked_at_tr": now.isoformat(timespec="seconds"), **after},
                                          ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    return {"days": days, "new": [x for x in lines if x not in told]}, added


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--from", dest="first", type=date.fromisoformat)
    parser.add_argument("--to", dest="last", type=date.fromisoformat)
    parser.add_argument("--notify", action="store_true", help="send new problems to the ntfy topic")
    args = parser.parse_args()
    now = datetime.now(run_loop.TZ)
    last = args.last or now.date() - timedelta(days=1)
    first = args.first or last - timedelta(days=LOOKBACK - 1)
    base = run_loop.required_base("PROGRAM_CSV_BASE_URL")
    run_loop.ensure_robots_allowed(base)
    report, added = run(base, args.data_dir, first, last, now)
    for day, x in report["days"].items():
        print("DAY", day, json.dumps({k: (len(v) if isinstance(v, list) else v) for k, v in x.items()}), flush=True)
    print(f"BACKFILL rows={added} new_alarms={len(report['new'])}")
    for line in report["new"]:
        print("ALARM", line)
    topic = os.environ.get("NTFY_TOPIC", "").strip()
    # Old gaps go to the status file only; a phone message is for what happened in the last three days.
    fresh = [line for line in report["new"] if line[:10] >= (now.date() - timedelta(days=3)).isoformat()]
    if fresh and args.notify and topic:
        live_analysis.ntfy_publish(topic, "BANKORAY veri eksiği\n" + "\n".join(fresh[:12]))
        print("NTFY result=SENT")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
