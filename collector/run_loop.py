from __future__ import annotations

"""Standalone GHA market collector.

No SQLite, model, engine, credentials, or local BANKORAY checkout dependency.
Configuration is supplied through GitHub Actions repository variables.
The private data repository is checked out by the workflow and passed as --data-dir.
"""

import argparse
import csv
import json
import os
import re
import time
import unicodedata
from datetime import date, datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlparse
from urllib.request import Request, urlopen
from urllib.robotparser import RobotFileParser
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Europe/Istanbul")
USER_AGENT = "BANKORAY-GHA-Collector/1.0 (automated race-market data collection)"
VERSION = "gha-jsonl-v1"
BUCKET_OFFSETS = {"T-10": 600, "T-5": 300, "T-2": 120}
# Store only observations close to a declared target. The precise offset is
# always recorded; this does not claim that a delayed workflow ran on time.
BUCKET_TOLERANCE_SECONDS = 150
MIN_REQUEST_INTERVAL_SECONDS = 1.0
LAST_REQUEST_MONOTONIC = 0.0
ROBOTS_CACHE: dict[str, RobotFileParser] = {}

HIPODROMES = {
    "ADANA": ["Adana"],
    "ANKARA": ["Ankara"],
    "ANTALYA": ["Antalya"],
    "BURSA": ["Bursa"],
    "DIYARBAKIR": ["Diyarbakır", "Diyarbakir"],
    "ELAZIG": ["Elazığ", "Elazig"],
    "ISTANBUL": ["İstanbul", "Istanbul"],
    "IZMIR": ["İzmir", "Izmir"],
    "KOCAELI": ["Kocaeli"],
    "SANLIURFA": ["Şanlıurfa", "Sanliurfa"],
}
RACE_HEADER = re.compile(
    r"^\s*(\d+)\s*\.\s*Ko(?:ş|s)u\s*:\s*(\d{1,2}[.:]\d{2})",
    re.IGNORECASE,
)


class CollectorError(RuntimeError):
    pass


def normalize(value: object) -> str:
    text = unicodedata.normalize("NFKD", str(value or "").strip().upper())
    return "".join(ch for ch in text if not unicodedata.combining(ch)).replace("İ", "I").replace("ı", "I")


def required_base(name: str) -> str:
    raw = os.environ.get(name, "").strip()
    parsed = urlparse(raw)
    if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
        raise CollectorError(f"CONFIG_INVALID:{name}")
    return raw.rstrip("/")


def throttle() -> None:
    global LAST_REQUEST_MONOTONIC
    now = time.monotonic()
    delay = MIN_REQUEST_INTERVAL_SECONDS - (now - LAST_REQUEST_MONOTONIC)
    if delay > 0:
        time.sleep(delay)
    LAST_REQUEST_MONOTONIC = time.monotonic()


def get_bytes(url: str) -> tuple[int, bytes, dict[str, str]]:
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
        raise CollectorError("URL_REJECTED")
    origin = f"{parsed.scheme}://{parsed.netloc}"
    if parsed.path != "/robots.txt":
        robots = ROBOTS_CACHE.get(origin)
        if robots is None:
            raise CollectorError("ROBOTS_NOT_CHECKED")
        if not robots.can_fetch(USER_AGENT, url):
            raise CollectorError("ROBOTS_DISALLOWED")
    throttle()
    request = Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json,text/csv,*/*"})
    try:
        with urlopen(request, timeout=20) as response:
            final = urlparse(response.geturl())
            if final.netloc.lower() != parsed.netloc.lower():
                raise CollectorError("CROSS_HOST_REDIRECT_REJECTED")
            return response.status, response.read(), {k.lower(): v for k, v in response.headers.items()}
    except HTTPError as exc:
        return exc.code, exc.read(), {k.lower(): v for k, v in exc.headers.items()}
    except (URLError, TimeoutError, OSError) as exc:
        raise CollectorError(f"NETWORK_FAILURE:{type(exc).__name__}") from None


def ensure_robots_allowed(base_url: str) -> None:
    parsed = urlparse(base_url)
    origin = f"{parsed.scheme}://{parsed.netloc}"
    if origin in ROBOTS_CACHE:
        return
    status, body, _ = get_bytes(origin + "/robots.txt")
    if status == 404:
        parser = RobotFileParser()
        parser.parse([])
        ROBOTS_CACHE[origin] = parser
        return
    if status != 200:
        raise CollectorError("ROBOTS_UNAVAILABLE_OR_NON_200")
    parser = RobotFileParser()
    parser.parse(body.decode("utf-8", errors="replace").splitlines())
    if not parser.can_fetch(USER_AGENT, base_url + "/"):
        raise CollectorError("ROBOTS_DISALLOWED")
    ROBOTS_CACHE[origin] = parser


def get_json(url: str) -> tuple[dict | None, dict[str, str], int]:
    status, body, headers = get_bytes(url)
    if status == 404:
        return None, headers, status
    if status != 200:
        return None, headers, status
    try:
        value = json.loads(body.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None, headers, status
    return (value if isinstance(value, dict) else None), headers, status


def csv_url(program_base: str, race_day: date, city: str) -> str:
    filename = f"{race_day:%d.%m.%Y}-{city}-GunlukYarisProgrami-TR.csv"
    return (
        f"{program_base}/{race_day:%Y}/{race_day:%Y-%m-%d}/CSV/"
        f"GunlukYarisProgrami/{quote(filename, safe='')}"
    )


def parse_date(raw: str) -> str | None:
    value = raw.strip()
    for pattern in ("%Y-%m-%d", "%d/%m/%Y", "%d.%m.%Y"):
        try:
            return datetime.strptime(value, pattern).date().isoformat()
        except ValueError:
            pass
    return None


def parse_program_csv(body: bytes, expected_date: str) -> tuple[str | None, dict[tuple[str, int], dict]]:
    text = body.decode("utf-8-sig", errors="replace")
    lines = text.splitlines()
    if not lines:
        return None, {}
    first = next(csv.reader([lines[0]], delimiter=";"))
    if len(first) < 3 or parse_date(first[2]) != expected_date:
        return None, {}
    track_key = normalize(first[0])
    races: dict[tuple[str, int], dict] = {}
    race_no: int | None = None
    post_time: str | None = None
    headers: list[str] | None = None

    for raw_line in lines[1:]:
        if not raw_line.strip():
            continue
        match = RACE_HEADER.match(raw_line)
        if match:
            race_no = int(match.group(1))
            post_time = match.group(2).replace(".", ":")
            headers = None
            continue

        cells = next(csv.reader([raw_line], delimiter=";"))
        if cells and normalize(cells[0]).replace(" ", "") in {"ATNO", "NO"} and any(
            "AT ISMI" in normalize(cell) for cell in cells[1:]
        ):
            headers = cells
            continue
        if headers is None or race_no is None:
            continue
        row = cells + [""] * max(0, len(headers) - len(cells))
        at_no_raw = row[0].strip() if row else ""
        if not at_no_raw.isdigit():
            continue
        key = (track_key, race_no)
        record = races.setdefault(key, {"track_key": track_key, "race_no": race_no, "post_time": post_time, "at_nos": set()})
        if record["post_time"] != post_time:
            raise CollectorError("PROGRAM_TIME_CONFLICT")
        record["at_nos"].add(int(at_no_raw))

    return track_key, races


def validate_checksum_date(checksum: dict, target: date) -> None:
    raw = str(checksum.get("date") or "").strip()
    if not raw:
        return
    normalized = parse_date(raw)
    if normalized is None:
        match = re.fullmatch(r"(\d{4})/(\d{1,2})/(\d{1,2})", raw)
        if match:
            normalized = f"{int(match.group(1)):04d}-{int(match.group(2)):02d}-{int(match.group(3)):02d}"
    if normalized is None:
        raise CollectorError("CHECKSUM_DATE_UNPARSEABLE")
    if normalized != target.isoformat():
        raise CollectorError("CHECKSUM_DATE_MISMATCH")


def parse_race_key(raw: str) -> tuple[str, int] | None:
    track_key, separator, number = raw.rpartition("-")
    if not separator or not number.isdigit() or not track_key:
        return None
    return normalize(track_key), int(number)


def choose_bucket(post_time: str, fetched_at: datetime) -> tuple[str, int, int] | None:
    hour, minute = map(int, post_time.split(":"))
    scheduled = fetched_at.replace(hour=hour, minute=minute, second=0, microsecond=0)
    seconds_to_start = int((scheduled - fetched_at).total_seconds())
    if seconds_to_start <= 0:
        return None
    bucket, target = min(BUCKET_OFFSETS.items(), key=lambda item: abs(seconds_to_start - item[1]))
    delta = seconds_to_start - target
    if abs(delta) > BUCKET_TOLERANCE_SECONDS:
        return None
    return bucket, seconds_to_start, delta


def parse_ganyan(raw: dict) -> dict[int, dict] | None:
    meta = (raw.get("data") or {}).get("muhtemeller") or {}
    bahisler = meta.get("bahisler")
    if not isinstance(bahisler, list):
        return None
    item = next(
        (value for value in bahisler if isinstance(value, dict) and (
            value.get("isGanyan") is True or value.get("B") == "GANYAN"
        )),
        None,
    )
    if not item or not isinstance(item.get("muhtemeller"), list):
        return None
    values: dict[int, dict] = {}
    for entry in item["muhtemeller"]:
        if not isinstance(entry, dict) or "S1" not in entry or "G" not in entry:
            return None
        try:
            at_no = int(str(entry["S1"]).strip())
            odds = float(str(entry["G"]).strip().replace(",", "."))
        except (TypeError, ValueError):
            return None
        if at_no <= 0 or not 1.0 < odds < 10000.0 or at_no in values:
            return None
        fav = entry.get("A")
        values[at_no] = {"ganyan": odds, "favori": fav if isinstance(fav, bool) else None}
    return values or None


def day_keys(day_index: dict) -> set[str]:
    races = ((day_index.get("data") or {}).get("yarislar") or [])
    if not isinstance(races, list):
        return set()
    return {
        str(row["KEY"]).strip()
        for row in races
        if isinstance(row, dict) and isinstance(row.get("KEY"), str) and row["KEY"].strip()
    }


def load_program_for_keys(program_base: str, target: date, market_keys: set[str]) -> dict[tuple[str, int], dict]:
    schedules: dict[tuple[str, int], dict] = {}
    for market_key in sorted(market_keys):
        wanted = normalize(market_key)
        cities = HIPODROMES.get(wanted)
        if not cities:
            continue
        ensure_robots_allowed(program_base)
        parsed_any = False
        for city in cities:
            status, body, _ = get_bytes(csv_url(program_base, target, city))
            if status == 404:
                continue
            if status != 200 or not body:
                continue
            track_key, races = parse_program_csv(body, target.isoformat())
            if track_key != wanted or not races:
                continue
            schedules.update(races)
            parsed_any = True
            break
        if not parsed_any:
            # Missing/unreadable official card is a hard skip for this track.
            continue
    return schedules


def existing_keys(path: Path) -> set[tuple[str, str, int, str]]:
    keys: set[tuple[str, str, int, str]] = set()
    if not path.is_file():
        return keys
    with path.open("r", encoding="utf-8") as source:
        for line in source:
            try:
                item = json.loads(line)
                keys.add((str(item["date"]), str(item["hipodrom_key"]), int(item["kosu_no"]), str(item["bucket"])))
            except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                # Preserve malformed historic lines; do not infer their identity.
                continue
    return keys


def collect(data_dir: Path, now: datetime) -> dict:
    checksum_base = required_base("MARKET_CHECKSUM_BASE_URL")
    cdn_base = required_base("MARKET_CDN_BASE_URL")
    program_base = required_base("PROGRAM_CSV_BASE_URL")
    for base in (checksum_base, cdn_base, program_base):
        ensure_robots_allowed(base)

    target = now.date()
    ref = target.strftime("%Y/%m/%d")
    checksum_url = f"{checksum_base}/muhtemeller/s/{ref}/checksum.json"
    checksum, _, status = get_json(checksum_url)
    if status == 404 or checksum is None:
        return {"status": "CHECKSUM_UNAVAILABLE", "insert_candidates": 0}
    validate_checksum_date(checksum, target)
    runs = checksum.get("runs")
    day = checksum.get("day")
    if not isinstance(runs, dict) or not runs or not day:
        return {"status": "NO_RACES_TODAY", "insert_candidates": 0}

    day_url = f"{cdn_base}/muhtemeller/s/{ref}/day-{day}.json"
    day_index, _, status = get_json(day_url)
    if status != 200 or day_index is None:
        return {"status": "DAY_INDEX_UNAVAILABLE", "insert_candidates": 0}
    available_keys = day_keys(day_index)
    tokens_by_race: dict[tuple[str, int], list] = {}
    for raw_key, tokens in runs.items():
        parsed = parse_race_key(str(raw_key))
        if parsed and str(parsed[0]) in {normalize(key) for key in available_keys}:
            tokens_by_race[parsed] = tokens if isinstance(tokens, list) else []

    market_keys = {key for key, _ in tokens_by_race}
    if not market_keys:
        return {"status": "NO_MATCHING_RACES", "insert_candidates": 0}
    schedules = load_program_for_keys(program_base, target, market_keys)
    existing_file = data_dir / "daily" / f"{target.isoformat()}.jsonl"
    seen = existing_keys(existing_file)
    candidates: list[dict] = []

    for race_key in sorted(tokens_by_race):
        schedule = schedules.get(race_key)
        tokens = tokens_by_race[race_key]
        if not schedule or not schedule["post_time"] or not schedule["at_nos"] or not tokens or not tokens[0]:
            continue
        preliminary = choose_bucket(schedule["post_time"], datetime.now(TZ))
        if preliminary is None:
            continue
        race_name, race_no = race_key
        url = f"{cdn_base}/muhtemeller/s/{ref}/{race_name}-{race_no}-{tokens[0]}.json"
        raw, headers, status = get_json(url)
        if status != 200 or raw is None:
            continue
        captured_at = datetime.now(TZ)
        selected = choose_bucket(schedule["post_time"], captured_at)
        if selected is None:
            continue
        bucket, seconds_to_start, bucket_delta = selected
        record_key = (target.isoformat(), race_name, race_no, bucket)
        if record_key in seen:
            continue
        market = parse_ganyan(raw)
        if not market:
            continue
        extra = set(market) - schedule["at_nos"]
        if extra:
            continue
        runners = []
        for at_no in sorted(schedule["at_nos"]):
            value = market.get(at_no)
            if value is None:
                runners.append({"at_no": at_no, "ganyan_muhtemel": None, "favori": None, "market_status": "MARKET_MISSING"})
            else:
                runners.append({"at_no": at_no, "ganyan_muhtemel": value["ganyan"], "favori": value["favori"], "market_status": "PRICED"})
        row = {
            "schema_version": 1,
            "source": "GHA_COLLECTOR",
            "date": target.isoformat(),
            "hipodrom_key": race_name,
            "kosu_no": race_no,
            "bucket": bucket,
            "bucket_target_seconds_to_start": BUCKET_OFFSETS[bucket],
            "actual_seconds_to_start": seconds_to_start,
            "bucket_delta_seconds": bucket_delta,
            "captured_at_tr": captured_at.isoformat(),
            "source_timestamp": ((raw.get("data") or {}).get("muhtemeller") or {}).get("timestamp"),
            "source_last_modified": headers.get("last-modified"),
            "collector_version": VERSION,
            "runners": runners,
        }
        candidates.append(row)
        seen.add(record_key)

    if not candidates:
        return {"status": "NO_BUCKET_OBSERVATIONS", "insert_candidates": 0}
    existing_file.parent.mkdir(parents=True, exist_ok=True)
    with existing_file.open("a", encoding="utf-8", newline="\n") as output:
        for row in candidates:
            output.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
    return {"status": "COLLECTED", "insert_candidates": len(candidates), "path": str(existing_file)}


def main() -> int:
    parser = argparse.ArgumentParser(description="Collect pre-race market observations to JSONL.")
    parser.add_argument("--data-dir", type=Path, required=True, help="Checked-out private data repository.")
    args = parser.parse_args()
    try:
        now = datetime.now(TZ)
        result = collect(args.data_dir, now)
    except CollectorError as exc:
        result = {"status": "STOPPED", "reason": str(exc)}
    except Exception as exc:  # Fail closed; do not print URLs, credentials, or payloads.
        result = {"status": "STOPPED", "reason": f"UNEXPECTED:{type(exc).__name__}"}
    print(json.dumps({"captured_at_tr": datetime.now(TZ).isoformat(), **result}, ensure_ascii=False))
    return 0 if result.get("status") in {"COLLECTED", "NO_BUCKET_OBSERVATIONS", "NO_RACES_TODAY"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
