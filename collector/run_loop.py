from __future__ import annotations

"""Long-running, append-only TJK market collector for GitHub Actions.

The private data repository is the only destination. This program never opens
SQLite and does not import or depend on the PC collector or model code.
"""

import argparse
import csv
import json
import os
import re
import subprocess
import sys
import time
import unicodedata
from datetime import date, datetime, time as dt_time, timedelta
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlparse
from urllib.request import Request, urlopen
from urllib.robotparser import RobotFileParser
from zoneinfo import ZoneInfo

from daily_report import append_result_observation, explicit_result_urls, regenerate_report

TZ = ZoneInfo("Europe/Istanbul")
USER_AGENT = "BANKORAY-GHA-Collector/1.0 (automated race-market data collection)"
VERSION = "gha-jsonl-v2"
BUCKET_OFFSETS = {"T-30": 1800, "T-10": 600, "T-5": 300, "T-2": 120}
BUCKET_TOLERANCE_SECONDS = 60
POLL_SECONDS = 60
MAX_RUNTIME_SECONDS = 340 * 60
PUSH_INTERVAL_SECONDS = 10 * 60
MIN_REQUEST_INTERVAL_SECONDS = 1.0
EARLY_START_BUFFER_SECONDS = 40 * 60
MAX_DAILY_CHAIN_LINKS = 4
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


class NetworkRetriesExhausted(CollectorError):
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


def short_url_name(url: str) -> str:
    parsed = urlparse(url)
    path = parsed.path
    if path.endswith("/robots.txt"):
        return f"{parsed.hostname or 'host'}/robots.txt"
    if path.endswith("/checksum.json"):
        return "checksum.json"
    match = re.search(r"/day-[^/]+\.json$", path)
    if match:
        return "day-index.json"
    if path.lower().endswith(".csv"):
        return "official-program.csv"
    name = path.rsplit("/", 1)[-1]
    match = re.match(r"([^-]+)-(\d+)-", name)
    if match:
        return f"race-market:{match.group(1)}-{match.group(2)}"
    return path.rsplit("/", 1)[-1] or "root"


def log_http(url: str, code: str, started: float, size: int) -> None:
    entry = {
        "tr": datetime.now(TZ).isoformat(timespec="seconds"),
        "name": short_url_name(url),
        "http": str(code),
        "ms": round((time.monotonic() - started) * 1000),
        "bytes": int(size),
    }

    print(
        f"HTTP TR={entry['tr']} URL={entry['name']} CODE={entry['http']} "
        f"MS={entry['ms']} BYTES={entry['bytes']}",
        flush=True,
    )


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
            raise CollectorError(f"ROBOTS_DISALLOWED:{short_url_name(url)}")
    throttle()
    started = time.monotonic()
    request = Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json,text/csv,*/*"})
    try:
        with urlopen(request, timeout=20) as response:
            final = urlparse(response.geturl())
            if final.netloc.lower() != parsed.netloc.lower():
                log_http(url, f"REDIRECT_{response.status}", started, 0)
                raise CollectorError("CROSS_HOST_REDIRECT_REJECTED")
            body = response.read()
            log_http(url, str(response.status), started, len(body))
            return response.status, body, {k.lower(): v for k, v in response.headers.items()}
    except HTTPError as exc:
        body = exc.read()
        log_http(url, str(exc.code), started, len(body))
        return exc.code, body, {k.lower(): v for k, v in exc.headers.items()}
    except (URLError, TimeoutError, OSError) as exc:
        reason = getattr(exc, "reason", exc)
        timeout = isinstance(reason, (TimeoutError,)) or "timed out" in str(reason).lower()
        code = "TIMEOUT" if timeout else "NETWORK_ERROR"
        log_http(url, code, started, 0)
        raise CollectorError(f"HTTP_{code}:{short_url_name(url)}") from None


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
        raise CollectorError(f"HTTP_{status}:robots.txt")
    parser = RobotFileParser()
    parser.parse(body.decode("utf-8", errors="replace").splitlines())
    if not parser.can_fetch(USER_AGENT, base_url + "/"):
        raise CollectorError("ROBOTS_DISALLOWED")
    ROBOTS_CACHE[origin] = parser


def require_http_ok(status: int, name: str, allow_404: bool = False) -> bool:
    if status == 200:
        return True
    if status == 404 and allow_404:
        return False
    if status == 403:
        raise CollectorError(f"HTTP_403:{name}")
    raise CollectorError(f"HTTP_{status}:{name}")


def get_json(url: str, allow_404: bool = False) -> tuple[dict | None, dict[str, str], int]:
    status, body, headers = get_bytes(url)
    if not require_http_ok(status, short_url_name(url), allow_404=allow_404):
        return None, headers, status
    try:
        value = json.loads(body.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise CollectorError(f"INVALID_JSON:{short_url_name(url)}") from None
    if not isinstance(value, dict):
        raise CollectorError(f"INVALID_JSON_ROOT:{short_url_name(url)}")
    return value, headers, status


NETWORK_RETRY_DELAYS = (5, 15, 45)


def with_network_retries(request_name: str, operation):
    """Retry transient transport failures once, then let the caller skip this cycle."""
    for attempt in range(len(NETWORK_RETRY_DELAYS) + 1):
        try:
            return operation()
        except CollectorError as exc:
            reason = str(exc)
            retryable = reason.startswith(("HTTP_NETWORK_ERROR:", "HTTP_TIMEOUT:"))
            if not retryable:
                raise
            if attempt == len(NETWORK_RETRY_DELAYS):
                raise NetworkRetriesExhausted(f"{request_name}:{reason}") from None
            delay = NETWORK_RETRY_DELAYS[attempt]
            print(
                f"RETRY TR={datetime.now(TZ).isoformat(timespec='seconds')} "
                f"REQUEST={request_name} RETRY={attempt + 1}/3 "
                f"ERROR={reason} WAIT_SECONDS={delay}",
                flush=True,
            )
            time.sleep(delay)
    raise NetworkRetriesExhausted(f"{request_name}:RETRIES_EXHAUSTED")


def csv_url(program_base: str, race_day: date, city: str) -> str:
    filename = f"{race_day:%d.%m.%Y}-{city}-GunlukYarisProgrami-TR.csv"
    return (
        f"{program_base}/{race_day:%Y}/{race_day:%Y-%m-%d}/CSV/"
        f"GunlukYarisProgrami/{quote(filename, safe='')}"
    )


def parse_date(raw: str) -> str | None:
    value = raw.strip()
    for pattern in ("%Y-%m-%d", "%d/%m/%Y", "%d.%m.%Y", "%Y/%m/%d"):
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
        record = races.setdefault(
            key,
            {"track_key": track_key, "race_no": race_no, "post_time": post_time, "at_nos": set()},
        )
        if record["post_time"] != post_time:
            raise CollectorError("PROGRAM_TIME_CONFLICT")
        record["at_nos"].add(int(at_no_raw))
    return track_key, races


def parse_race_key(raw: str) -> tuple[str, int] | None:
    track_key, separator, number = raw.rpartition("-")
    if not separator or not number.isdigit() or not track_key:
        return None
    return normalize(track_key), int(number)


def get_race_token(value: object) -> str | None:
    if isinstance(value, list):
        return str(value[0]).strip() if value and value[0] else None
    if isinstance(value, str):
        return value.strip() or None
    if isinstance(value, dict):
        for key in ("token", "hash", "id", "run", "t"):
            found = value.get(key)
            if isinstance(found, str) and found.strip():
                return found.strip()
        for key in ("tokens", "values"):
            found = value.get(key)
            if isinstance(found, list) and found and found[0]:
                return str(found[0]).strip()
    return None


def find_timestamp_diff(value: object) -> object | None:
    if isinstance(value, dict):
        for key, child in value.items():
            if normalize(key).replace("_", "") == "TIMESTAMPDIFF":
                return child
        for child in value.values():
            found = find_timestamp_diff(child)
            if found is not None:
                return found
    elif isinstance(value, list):
        for child in value:
            found = find_timestamp_diff(child)
            if found is not None:
                return found
    return None


def diff_seconds(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    raw = str(value).strip()
    try:
        return float(raw.replace(",", "."))
    except ValueError:
        pass
    parts = raw.split(":")
    if len(parts) == 3:
        try:
            return float(parts[0]) * 3600 + float(parts[1]) * 60 + float(parts[2])
        except ValueError:
            return None
    return None


def nearest_bucket(seconds_to_start: float | None) -> tuple[str, int, float] | None:
    if seconds_to_start is None or seconds_to_start <= 0:
        return None
    bucket, target = min(BUCKET_OFFSETS.items(), key=lambda item: abs(seconds_to_start - item[1]))
    return bucket, target, seconds_to_start - target


def choose_bucket(seconds_to_start: float | None) -> tuple[str, int, float] | None:
    nearest = nearest_bucket(seconds_to_start)
    if nearest is None:
        return None
    bucket, _, delta = nearest
    if abs(delta) > BUCKET_TOLERANCE_SECONDS:
        return None
    return bucket, int(seconds_to_start), delta


def parse_ganyan(raw: dict) -> dict[int, dict] | None:
    data = raw.get("data")
    meta = data.get("muhtemeller") if isinstance(data, dict) else None
    if not isinstance(meta, dict):
        return None
    bahisler = meta.get("bahisler")
    if not isinstance(bahisler, list):
        return None
    item = next((value for value in bahisler if isinstance(value, dict) and
                 (value.get("isGanyan") is True or value.get("B") == "GANYAN")), None)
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


def log_skip(race_key, bucket: str, reason: str, details: str = "", logged=None) -> None:
    signature = (race_key, bucket, reason)
    if logged is not None:
        if signature in logged:
            return
        logged.add(signature)
    suffix = f" {details}" if details else ""
    print(f"SKIP TR={datetime.now(TZ).isoformat(timespec='seconds')} "
          f"RACE={race_key[0]}-{race_key[1]} BUCKET={bucket} REASON={reason}{suffix}", flush=True)


def dispatch_chain_if_needed(target: date, schedules: dict, end_reason: str) -> None:
    if end_reason != "MAX_RUNTIME_340M":
        return
    now = datetime.now(TZ)
    pending = []
    for key, schedule in schedules.items():
        post_time = schedule.get("post_time")
        when = race_datetime(target, post_time) if post_time else None
        if when and when > now:
            pending.append((key, when))
    if not pending:
        print(f"CHAIN TR={now.isoformat(timespec='seconds')} result=NO_UNSTARTED_RACES", flush=True)
        return
    if not (os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")):
        raise CollectorError("CHAIN_TOKEN_MISSING")
    try:
        listed = subprocess.run(["gh", "run", "list", "--workflow", "collect.yml", "--limit", "100",
                                 "--json", "displayTitle"], capture_output=True, text=True,
                                encoding="utf-8", errors="replace", check=False)
    except OSError as exc:
        raise CollectorError(f"CHAIN_GH_UNAVAILABLE:{type(exc).__name__}") from None
    if listed.returncode:
        raise CollectorError(f"CHAIN_RUN_LIST_FAILED:{listed.stderr.strip()[:200]}")
    try:
        runs = json.loads(listed.stdout)
    except json.JSONDecodeError:
        raise CollectorError("CHAIN_RUN_LIST_INVALID_JSON") from None
    marker = f"[chain:{target.isoformat()}:"
    count = sum(1 for row in runs if isinstance(row, dict) and marker in str(row.get("displayTitle") or ""))
    if count >= MAX_DAILY_CHAIN_LINKS:
        print(f"CHAIN TR={now.isoformat(timespec='seconds')} result=LIMIT_REACHED count={count} "
              f"max={MAX_DAILY_CHAIN_LINKS} unstarted={len(pending)}", flush=True)
        return
    depth = count + 1
    try:
        result = subprocess.run(["gh", "workflow", "run", "collect.yml", "--ref", "main",
                                 "-f", f"chain_date={target.isoformat()}",
                                 "-f", f"chain_depth={depth}"], capture_output=True, text=True,
                                encoding="utf-8", errors="replace", check=False)
    except OSError as exc:
        raise CollectorError(f"CHAIN_GH_UNAVAILABLE:{type(exc).__name__}") from None
    if result.returncode:
        raise CollectorError(f"CHAIN_DISPATCH_FAILED:{result.stderr.strip()[:200]}")
    key = pending[0][0]
    print(f"CHAIN TR={datetime.now(TZ).isoformat(timespec='seconds')} result=DISPATCHED "
          f"date={target.isoformat()} depth={depth} unstarted={len(pending)} "
          f"first={key[0]}-{key[1]}", flush=True)

def load_program_for_keys(
    program_base: str, target: date, market_keys: set[tuple[str, int]]
) -> dict[tuple[str, int], dict]:
    schedules: dict[tuple[str, int], dict] = {}
    logged_skips: set[tuple[tuple[str, int], str, str]] = set()
    last_program_probe = 0.0
    tracks = sorted({track for track, _ in market_keys})
    for wanted in tracks:
        cities = HIPODROMES.get(wanted)
        if not cities:
            continue
        ensure_robots_allowed(program_base)
        for city in cities:
            status, body, _ = get_bytes(csv_url(program_base, target, city))
            if status == 404:
                continue
            require_http_ok(status, "official-program.csv")
            track_key, races = parse_program_csv(body, target.isoformat())
            if track_key == wanted and races:
                schedules.update(races)
                break
    return schedules


def date_paths(data_dir: Path, target: date) -> tuple[Path, Path]:
    jsonl = data_dir / f"{target:%Y}" / f"{target:%m}" / f"{target:%d}.jsonl"
    heartbeat = data_dir / "heartbeat" / f"{target.isoformat()}.json"
    return jsonl, heartbeat


def existing_keys(path: Path, target: date) -> set[tuple[str, str, int, str]]:
    keys: set[tuple[str, str, int, str]] = set()
    if not path.is_file():
        return keys
    with path.open("r", encoding="utf-8") as source:
        for line in source:
            try:
                item = json.loads(line)
                keys.add(
                    (
                        str(item["date"]),
                        str(item["hipodrom_key"]),
                        int(item["kosu_no"]),
                        str(item["bucket"]),
                    )
                )
            except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                continue
    return keys


def write_heartbeat(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def git_run(data_dir: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(data_dir), *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )


def push_data(data_dir: Path, jsonl_path: Path, heartbeat_path: Path, result_path: Path,
              target: date, schedules: dict) -> bool:
    report_path = regenerate_report(data_dir, target, schedules, result_path)
    rel_jsonl = jsonl_path.relative_to(data_dir).as_posix()
    rel_heartbeat = heartbeat_path.relative_to(data_dir).as_posix()
    rel_result = result_path.relative_to(data_dir).as_posix()
    rel_report = report_path.relative_to(data_dir).as_posix()
    added = git_run(data_dir, ["add", "--all", "--", rel_jsonl, rel_heartbeat, rel_result, rel_report])
    if added.returncode != 0:
        print(f"GIT_ADD_ERROR rc={added.returncode} detail={added.stderr.strip()}", flush=True)
        return False
    diff = git_run(data_dir, ["diff", "--cached", "--quiet"])
    if diff.returncode == 0:
        print(f"GIT_PUSH TR={datetime.now(TZ).isoformat(timespec='seconds')} result=NOOP", flush=True)
        return True
    if diff.returncode != 1:
        print(f"GIT_DIFF_ERROR rc={diff.returncode} detail={diff.stderr.strip()}", flush=True)
        return False
    commit = git_run(
        data_dir,
        [
            "-c", "user.name=github-actions[bot]",
            "-c", "user.email=41898282+github-actions[bot]@users.noreply.github.com",
            "commit", "-m", "collector: append market snapshots",
        ],
    )
    if commit.returncode != 0:
        print(f"GIT_COMMIT_ERROR rc={commit.returncode} detail={commit.stderr.strip()}", flush=True)
        return False
    push = git_run(data_dir, ["push", "origin", "HEAD:main"])
    if push.returncode == 0:
        print(f"GIT_PUSH TR={datetime.now(TZ).isoformat(timespec='seconds')} result=OK", flush=True)
        return True
    detail = (push.stdout + "\n" + push.stderr).strip()
    conflict = any(word in detail.lower() for word in ("non-fast-forward", "fetch first", "rejected"))
    if not conflict:
        print(f"GIT_PUSH_ERROR rc={push.returncode} detail={detail}", flush=True)
        return False
    fetch = git_run(data_dir, ["fetch", "origin", "main"])
    if fetch.returncode != 0:
        print(f"GIT_FETCH_ERROR rc={fetch.returncode} detail={fetch.stderr.strip()}", flush=True)
        return False
    rebase = git_run(data_dir, ["pull", "--rebase", "origin", "main"])
    if rebase.returncode != 0:
        git_run(data_dir, ["rebase", "--abort"])
        print(f"GIT_REBASE_ERROR rc={rebase.returncode} detail={rebase.stderr.strip()}", flush=True)
        return False
    retry = git_run(data_dir, ["push", "origin", "HEAD:main"])
    if retry.returncode == 0:
        print(f"GIT_PUSH TR={datetime.now(TZ).isoformat(timespec='seconds')} result=OK_AFTER_REBASE", flush=True)
        return True
    detail = (retry.stdout + "\n" + retry.stderr).strip()
    print(f"GIT_PUSH_RETRY_ERROR rc={retry.returncode} detail={detail}", flush=True)
    return False


def fetch_runs(checksum_base: str, target: date) -> tuple[dict, int]:
    ref = target.strftime("%Y/%m/%d")
    url = f"{checksum_base}/muhtemeller/s/{ref}/checksum.json"
    checksum, _, status = get_json(url, allow_404=True)
    if status == 404:
        return {"__checksum_404__": True}, status
    if checksum is None:
        raise CollectorError("CHECKSUM_UNAVAILABLE")
    raw_runs = checksum.get("runs")
    if raw_runs is None:
        raise CollectorError("CHECKSUM_RUNS_MISSING")
    if not isinstance(raw_runs, (dict, list)):
        raise CollectorError("CHECKSUM_RUNS_INVALID")
    return checksum, status


def parse_runs(checksum: dict) -> list[tuple[tuple[str, int], object, str | None]]:
    raw_runs = checksum.get("runs")
    if isinstance(raw_runs, dict):
        items = raw_runs.items()
    elif isinstance(raw_runs, list):
        items = []
        for row in raw_runs:
            if not isinstance(row, dict):
                continue
            key = row.get("key") or row.get("raceKey") or row.get("KEY")
            if key:
                items.append((str(key), row))
    else:
        return []
    result = []
    for raw_key, value in items:
        race_key = parse_race_key(str(raw_key))
        if race_key is None:
            continue
        token = get_race_token(value)
        result.append((race_key, value, token))
    return result


def race_datetime(target: date, post_time: str) -> datetime | None:
    try:
        hour, minute = map(int, post_time.replace(".", ":").split(":")[:2])
        return datetime.combine(target, dt_time(hour, minute), TZ)
    except (ValueError, TypeError):
        return None


def collect_loop(data_dir: Path) -> int:
    checksum_base = required_base("MARKET_CHECKSUM_BASE_URL")
    cdn_base = required_base("MARKET_CDN_BASE_URL")
    program_base = required_base("PROGRAM_CSV_BASE_URL")
    for base in (checksum_base, cdn_base, program_base):
        ensure_robots_allowed(base)

    target = datetime.now(TZ).date()
    jsonl_path, heartbeat_path = date_paths(data_dir, target)
    result_path = jsonl_path.with_name(f"{target:%d}_sonuc.jsonl")
    jsonl_path.parent.mkdir(parents=True, exist_ok=True)
    jsonl_path.touch(exist_ok=True)
    seen = existing_keys(jsonl_path, target)
    started = time.monotonic()
    last_push = started
    written_total = 0
    cycle_no = 0
    end_reason = "RUNNING"
    schedules: dict[tuple[str, int], dict] = {}
    logged_skips: set[tuple[tuple[str, int], str, str]] = set()
    last_program_probe = 0.0
    probe_keys = {(track, 0) for track in HIPODROMES}
    schedules.update(load_program_for_keys(program_base, target, probe_keys))
    last_program_probe = time.monotonic()
    print(f"PROGRAM TR={datetime.now(TZ).isoformat(timespec='seconds')} OFFICIAL_RACES={len(schedules)}", flush=True)
    heartbeat = {
        "source": "GHA_COLLECTOR",
        "date": target.isoformat(),
        "collector_version": VERSION,
        "started_at_tr": datetime.now(TZ).isoformat(),
        "updated_at_tr": datetime.now(TZ).isoformat(),
        "run_id": os.environ.get("GITHUB_RUN_ID"),
        "status": "RUNNING",
        "cycles": 0,
        "race_count": None,
        "next_race": None,
        "next_minutes": None,
        "written_buckets": 0,
        "end_reason": None,
    }
    write_heartbeat(heartbeat_path, heartbeat)

    try:
        while True:
            if time.monotonic() - started >= MAX_RUNTIME_SECONDS:
                end_reason = "MAX_RUNTIME_340M"
                break
            cycle_start = time.monotonic()
            cycle_no += 1
            loop_written = 0
            heartbeat.pop("error", None)
            try:
                checksum, checksum_status = with_network_retries(
                    "checksum.json", lambda: fetch_runs(checksum_base, target)
                )
            except NetworkRetriesExhausted as exc:
                now = datetime.now(TZ)
                heartbeat.update(
                    updated_at_tr=now.isoformat(),
                    cycles=cycle_no,
                    status="NET_FAIL",
                    error=str(exc),
                    written_buckets=written_total,
                    last_cycle_written=0,
                )
                write_heartbeat(heartbeat_path, heartbeat)
                print(
                    f"NET_FAIL TR={now.isoformat(timespec='seconds')} CYCLE={cycle_no} "
                    f"REQUEST=checksum.json ATTEMPTS=4 ERROR={exc}",
                    flush=True,
                )
                print(
                    f"SUMMARY TR={now.isoformat(timespec='seconds')} "
                    f"TOTAL_RACES=YOK NEXT=YOK NEXT_MIN=YOK WRITTEN_THIS_CYCLE=0 NET_FAIL=1",
                    flush=True,
                )
                if time.monotonic() - last_push >= PUSH_INTERVAL_SECONDS:
                    if not push_data(data_dir, jsonl_path, heartbeat_path, result_path, target, schedules):
                        raise CollectorError("GIT_PUSH_FAILED")
                    last_push = time.monotonic()
                wait = max(0.0, POLL_SECONDS - (time.monotonic() - cycle_start))
                time.sleep(wait)
                continue
            if checksum.get("__checksum_404__"):
                heartbeat.update(
                    updated_at_tr=datetime.now(TZ).isoformat(),
                    cycles=cycle_no,
                    status="CHECKSUM_404_WAITING",
                    race_count=None,
                    next_race=None,
                    next_minutes=None,
                    written_buckets=written_total,
                    last_cycle_written=0,
                )
                write_heartbeat(heartbeat_path, heartbeat)
                print(
                    f"SUMMARY TR={datetime.now(TZ).isoformat(timespec='seconds')} "
                    f"TOTAL_RACES=YOK NEXT=YOK NEXT_MIN=YOK WRITTEN_THIS_CYCLE=0 "
                    f"CHECKSUM_HTTP={checksum_status}",
                    flush=True,
                )
                if time.monotonic() - last_program_probe >= PUSH_INTERVAL_SECONDS:
                    probe_keys = {(track, 0) for track in HIPODROMES}
                    schedules.update(load_program_for_keys(program_base, target, probe_keys))
                    last_program_probe = time.monotonic()
                now = datetime.now(TZ)
                future = []
                for key, schedule in schedules.items():
                    post = schedule.get("post_time")
                    when = race_datetime(target, post) if post else None
                    if when and when > now:
                        future.append((key, when))
                if future:
                    key, when = min(future, key=lambda item: item[1])
                    until = (when - now).total_seconds()
                    delay = max(1.0, until - EARLY_START_BUFFER_SECONDS) if until > EARLY_START_BUFFER_SECONDS else POLL_SECONDS
                    next_name = f"{key[0]}-{key[1]}"
                    next_min = round(until / 60, 2)
                    wait_reason = "FIRST_RACE_OVER_40M" if until > EARLY_START_BUFFER_SECONDS else "CHECKSUM_404_WAITING"
                else:
                    delay = PUSH_INTERVAL_SECONDS
                    next_name = None
                    next_min = None
                    wait_reason = "CHECKSUM_404_NO_PROGRAM"
                runtime_left = max(0.0, MAX_RUNTIME_SECONDS - (time.monotonic() - started))
                delay = min(delay, PUSH_INTERVAL_SECONDS, runtime_left)
                if delay <= 0:
                    end_reason = "MAX_RUNTIME_340M"
                    break
                heartbeat.update(updated_at_tr=now.isoformat(), cycles=cycle_no,
                                 status="WAITING_FOR_RACES", next_race=next_name,
                                 next_minutes=next_min, written_buckets=written_total,
                                 last_cycle_written=0)
                write_heartbeat(heartbeat_path, heartbeat)
                print(f"WAIT TR={now.isoformat(timespec='seconds')} NEXT={next_name or 'YOK'} "
                      f"NEXT_MIN={next_min if next_min is not None else 'YOK'} "
                      f"WAIT_SECONDS={int(delay)} REASON={wait_reason}", flush=True)
                if time.monotonic() - last_push >= PUSH_INTERVAL_SECONDS:
                    if not push_data(data_dir, jsonl_path, heartbeat_path, result_path, target, schedules):
                        raise CollectorError("GIT_PUSH_FAILED")
                    last_push = time.monotonic()
                time.sleep(delay)
                continue
            else:
                if "sonuclar" in checksum:
                    result_payload = checksum.get("sonuclar")
                    added_result = append_result_observation(result_path, target, result_payload)
                    if added_result:
                        print(f"RESULT TR={datetime.now(TZ).isoformat(timespec='seconds')} "
                              "status=FORMAT_UNVERIFIED source=checksum.sonuclar", flush=True)
                    allowed_hosts = {urlparse(base).netloc.lower() for base in
                                     (checksum_base, cdn_base, program_base)}
                    for result_url in explicit_result_urls(result_payload):
                        parsed_result_url = urlparse(result_url)
                        if parsed_result_url.netloc.lower() not in allowed_hosts:
                            print("RESULT_LINK_SKIP reason=HOST_NOT_ALLOWLISTED", flush=True)
                            continue
                        ensure_robots_allowed(f"{parsed_result_url.scheme}://{parsed_result_url.netloc}")
                        result_status, result_body, _ = get_bytes(result_url)
                        if result_status == 200:
                            try:
                                linked_payload = json.loads(result_body.decode("utf-8-sig"))
                            except (UnicodeDecodeError, json.JSONDecodeError):
                                linked_payload = result_body.decode("utf-8", errors="replace")
                            append_result_observation(result_path, target, linked_payload, result_url)
                validate_date = checksum.get("date")
                if validate_date:
                    parsed_date = parse_date(str(validate_date))
                    if parsed_date and parsed_date != target.isoformat():
                        raise CollectorError("CHECKSUM_DATE_MISMATCH")
                raw_runs = checksum.get("runs")
                raw_race_count = len(raw_runs) if isinstance(raw_runs, (dict, list)) else 0
                all_runs = parse_runs(checksum)
                if raw_race_count > 0 and not all_runs:
                    raise CollectorError("CHECKSUM_RUNS_UNPARSEABLE")
                runs = [entry for entry in all_runs if entry[0][0] in HIPODROMES]
                race_count = len(runs)
                print(
                    f"CHECKSUM TR={datetime.now(TZ).isoformat(timespec='seconds')} "
                    f"HTTP={checksum_status} RACES={raw_race_count} PARSED={len(all_runs)} "
                    f"TR_TRACKED={race_count}",
                    flush=True,
                )
                if raw_race_count == 0:
                    if time.monotonic() - last_program_probe >= PUSH_INTERVAL_SECONDS:
                        probe_keys = {(track, 0) for track in HIPODROMES}
                        schedules.update(load_program_for_keys(program_base, target, probe_keys))
                        last_program_probe = time.monotonic()
                    now = datetime.now(TZ)
                    future = []
                    for key, schedule in schedules.items():
                        post = schedule.get("post_time")
                        when = race_datetime(target, post) if post else None
                        if when and when > now:
                            future.append((key, when))
                    if future:
                        key, when = min(future, key=lambda item: item[1])
                        until = (when - now).total_seconds()
                        delay = max(1.0, until - EARLY_START_BUFFER_SECONDS) if until > EARLY_START_BUFFER_SECONDS else POLL_SECONDS
                        next_name = f"{key[0]}-{key[1]}"
                        next_min = round(until / 60, 2)
                        wait_reason = "FIRST_RACE_OVER_40M" if until > EARLY_START_BUFFER_SECONDS else "WAITING_FOR_MARKET_RUNS"
                    else:
                        delay = PUSH_INTERVAL_SECONDS
                        next_name = None
                        next_min = None
                        wait_reason = "WAITING_FOR_PROGRAM_OR_MARKET_RUNS"
                    runtime_left = max(0.0, MAX_RUNTIME_SECONDS - (time.monotonic() - started))
                    delay = min(delay, PUSH_INTERVAL_SECONDS, runtime_left)
                    if delay <= 0:
                        end_reason = "MAX_RUNTIME_340M"
                        break
                    heartbeat.update(updated_at_tr=now.isoformat(), cycles=cycle_no,
                                     status="WAITING_FOR_RACES", race_count=0,
                                     tracked_race_count=0, next_race=next_name,
                                     next_minutes=next_min, written_buckets=written_total,
                                     last_cycle_written=0)
                    write_heartbeat(heartbeat_path, heartbeat)
                    print(f"WAIT TR={now.isoformat(timespec='seconds')} NEXT={next_name or 'YOK'} "
                          f"NEXT_MIN={next_min if next_min is not None else 'YOK'} "
                          f"WAIT_SECONDS={int(delay)} REASON={wait_reason}", flush=True)
                    if time.monotonic() - last_push >= PUSH_INTERVAL_SECONDS:
                        if not push_data(data_dir, jsonl_path, heartbeat_path, result_path, target, schedules):
                            raise CollectorError("GIT_PUSH_FAILED")
                        last_push = time.monotonic()
                    time.sleep(delay)
                    continue

                market_keys = {race_key for race_key, _, _ in runs}
                if not market_keys:
                    heartbeat.update(
                        updated_at_tr=datetime.now(TZ).isoformat(),
                        cycles=cycle_no,
                        status="NO_SUPPORTED_TURKISH_RACES",
                        race_count=raw_race_count,
                        tracked_race_count=0,
                        next_race=None,
                        next_minutes=None,
                        written_buckets=written_total,
                        last_cycle_written=0,
                    )
                    write_heartbeat(heartbeat_path, heartbeat)
                    print(
                        f"SUMMARY TR={datetime.now(TZ).isoformat(timespec='seconds')} "
                        f"TOTAL_RACES={raw_race_count} TR_TRACKED=0 NEXT=YOK "
                        f"NEXT_MIN=YOK WRITTEN_THIS_CYCLE=0",
                        flush=True,
                    )
                    elapsed = time.monotonic() - started
                    if elapsed >= MAX_RUNTIME_SECONDS:
                        end_reason = "MAX_RUNTIME_340M"
                        break
                    if time.monotonic() - last_push >= PUSH_INTERVAL_SECONDS:
                        if not push_data(data_dir, jsonl_path, heartbeat_path, result_path, target, schedules):
                            raise CollectorError("GIT_PUSH_FAILED")
                        last_push = time.monotonic()
                    wait = max(0.0, POLL_SECONDS - (time.monotonic() - cycle_start))
                    time.sleep(wait)
                    continue
                if not schedules or not all(key in schedules for key in market_keys):
                    schedules.update(load_program_for_keys(program_base, target, market_keys))
                now = datetime.now(TZ)
                future = []
                for key, schedule in schedules.items():
                    post = schedule.get("post_time")
                    when = race_datetime(target, post) if post else None
                    if when and when > now:
                        future.append((key, when))
                if future:
                    first_key, first_start = min(future, key=lambda item: item[1])
                    until = (first_start - now).total_seconds()
                    if until > EARLY_START_BUFFER_SECONDS:
                        remaining = max(0.0, MAX_RUNTIME_SECONDS - (time.monotonic() - started))
                        delay = min(until - EARLY_START_BUFFER_SECONDS, PUSH_INTERVAL_SECONDS, remaining)
                        if delay <= 0:
                            end_reason = "MAX_RUNTIME_340M"
                            break
                        heartbeat.update(updated_at_tr=datetime.now(TZ).isoformat(), cycles=cycle_no,
                                         status="WAITING_FOR_FIRST_WINDOW", race_count=race_count,
                                         next_race=f"{first_key[0]}-{first_key[1]}",
                                         next_minutes=round(until / 60, 2), written_buckets=written_total,
                                         last_cycle_written=0)
                        write_heartbeat(heartbeat_path, heartbeat)
                        print(f"WAIT TR={datetime.now(TZ).isoformat(timespec='seconds')} "
                              f"NEXT={first_key[0]}-{first_key[1]} NEXT_MIN={round(until/60,2)} "
                              f"WAIT_SECONDS={int(delay)} REASON=FIRST_RACE_OVER_40M", flush=True)
                        if time.monotonic() - last_push >= PUSH_INTERVAL_SECONDS:
                            if not push_data(data_dir, jsonl_path, heartbeat_path, result_path, target, schedules):
                                raise CollectorError("GIT_PUSH_FAILED")
                            last_push = time.monotonic()
                        time.sleep(delay)
                        continue

                timestamps: list[tuple[float, tuple[str, int], object]] = []
                market_net_fail: tuple[tuple[str, int], str] | None = None
                for race_key, run_value, token in runs:
                    schedule = schedules.get(race_key)
                    raw_diff = find_timestamp_diff(run_value)
                    diff = diff_seconds(raw_diff)
                    race_raw = None
                    headers: dict[str, str] = {}
                    status: int | str = "NO_TOKEN"
                    market_meta: dict = {}
                    if token:
                        track, race_no = race_key
                        ref = target.strftime("%Y/%m/%d")
                        url = f"{cdn_base}/muhtemeller/s/{ref}/{track}-{race_no}-{token}.json"
                        try:
                            race_raw, headers, status = with_network_retries(
                                f"race-market:{track}-{race_no}",
                                lambda: get_json(url, allow_404=True),
                            )
                        except NetworkRetriesExhausted as exc:
                            failed = choose_bucket(diff)
                            nearest = nearest_bucket(diff)
                            bucket_name = failed[0] if failed else (nearest[0] if nearest else "UNKNOWN")
                            log_skip(race_key, bucket_name, "NET_FAIL",
                                     f"ATTEMPTS=4 ERROR={exc}", logged_skips)
                            market_net_fail = (race_key, str(exc))
                            break
                        except CollectorError as exc:
                            message = str(exc)
                            if message.startswith(("INVALID_JSON:", "INVALID_JSON_ROOT:")):
                                status = "INVALID_JSON"
                            else:
                                failed = choose_bucket(diff)
                                nearest = nearest_bucket(diff)
                                log_skip(race_key, failed[0] if failed else (nearest[0] if nearest else "UNKNOWN"),
                                         "MARKET_REQUEST_FAILED", f"ERROR={message}", logged_skips)
                                raise
                        if status == 403:
                            failed = choose_bucket(diff)
                            log_skip(race_key, failed[0] if failed else "UNKNOWN", "HTTP_403", logged=logged_skips)
                            raise CollectorError(f"HTTP_403:race-market:{track}-{race_no}")
                        if status not in (200, 404, "INVALID_JSON"):
                            raise CollectorError(f"HTTP_{status}:race-market:{track}-{race_no}")
                        if race_raw is not None:
                            data = race_raw.get("data")
                            maybe_meta = data.get("muhtemeller") if isinstance(data, dict) else None
                            market_meta = maybe_meta if isinstance(maybe_meta, dict) else {}
                            candidate_diff = find_timestamp_diff(race_raw)
                            if candidate_diff is not None:
                                raw_diff = candidate_diff
                                diff = diff_seconds(candidate_diff)
                    print(f"RACE TR={datetime.now(TZ).isoformat(timespec='seconds')} "
                          f"RACE={race_key[0]}-{race_key[1]} HTTP={status} "
                          f"timestampDiff={json.dumps(raw_diff, ensure_ascii=False)} diff_seconds={diff}",
                          flush=True)
                    if diff is not None and diff > 0:
                        timestamps.append((diff, race_key, raw_diff))
                    nearest = nearest_bucket(diff)
                    choice = choose_bucket(diff)
                    if choice is None:
                        if diff is not None and diff <= 0:
                            log_skip(race_key, "NONE", "POST_TIME_PASSED", logged=logged_skips)
                        elif nearest:
                            log_skip(race_key, nearest[0], "OUTSIDE_TOLERANCE",
                                     f"DELTA_SECONDS={nearest[2]:.1f}", logged_skips)
                        else:
                            log_skip(race_key, "UNKNOWN", "TIMESTAMP_UNKNOWN", logged=logged_skips)
                        continue
                    bucket, seconds_to_start, bucket_delta = choice
                    record_key = (target.isoformat(), race_key[0], race_key[1], bucket)
                    if record_key in seen:
                        log_skip(race_key, bucket, "ALREADY_WRITTEN", logged=logged_skips)
                        continue

                    market = parse_ganyan(race_raw) if race_raw is not None else None
                    official = set(schedule.get("at_nos", set())) if schedule else set()
                    if race_raw is None:
                        record_status = "MARKET_TOKEN_MISSING" if status == "NO_TOKEN" else f"MARKET_HTTP_{status}"
                    elif market is None:
                        bahisler = market_meta.get("bahisler")
                        record_status = "EMPTY_MUHTEMEL" if not isinstance(bahisler, list) or not bahisler else "PARSE_FAIL"
                    elif not schedule or not official:
                        record_status = "PROGRAM_MISSING"
                    elif set(market) - official:
                        record_status = "PROGRAM_MISMATCH"
                    else:
                        record_status = "OK"
                    numbers = sorted(official or (set(market) if market else set()))
                    runners = []
                    for at_no in numbers:
                        value = market.get(at_no) if market else None
                        if value is None:
                            runner_status = record_status if record_status != "OK" else "MARKET_MISSING"
                            runners.append({"at_no": at_no, "ganyan_muhtemel": None,
                                            "favori": None, "market_status": runner_status})
                        else:
                            runners.append({"at_no": at_no, "ganyan_muhtemel": value["ganyan"],
                                            "favori": value["favori"], "market_status": "PRICED"})
                    captured_at = datetime.now(TZ)
                    row = {
                        "schema_version": 2, "source": "GHA_COLLECTOR", "date": target.isoformat(),
                        "hipodrom_key": race_key[0], "kosu_no": race_key[1], "bucket": bucket,
                        "bucket_target_seconds_to_start": BUCKET_OFFSETS[bucket],
                        "actual_seconds_to_start": seconds_to_start, "bucket_delta_seconds": bucket_delta,
                        "timestampDiff_raw": raw_diff, "timestampDiff_seconds": diff,
                        "captured_at_tr": captured_at.isoformat(), "source_timestamp": market_meta.get("timestamp"),
                        "source_last_modified": headers.get("last-modified"), "collector_version": VERSION,
                        "record_status": record_status, "market_http_status": status,
                        "unexpected_market_at_nos": sorted(set(market or {}) - official) if official else [],
                        "runners": runners,
                    }
                    with jsonl_path.open("a", encoding="utf-8", newline="\n") as output:
                        output.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
                    seen.add(record_key)
                    loop_written += 1
                    written_total += 1
                    print(f"CAPTURE TR={captured_at.isoformat(timespec='seconds')} "
                          f"RACE={race_key[0]}-{race_key[1]} BUCKET={bucket} "
                          f"STATUS={record_status} HTTP={status} RUNNERS={len(runners)}", flush=True)

                if market_net_fail:
                    failed_race, failure = market_net_fail
                    now = datetime.now(TZ)
                    heartbeat.update(
                        updated_at_tr=now.isoformat(),
                        cycles=cycle_no,
                        status="NET_FAIL",
                        error=failure,
                        race_count=raw_race_count,
                        tracked_race_count=race_count,
                        next_race=None,
                        next_minutes=None,
                        written_buckets=written_total,
                        last_cycle_written=loop_written,
                    )
                    write_heartbeat(heartbeat_path, heartbeat)
                    print(
                        f"NET_FAIL TR={now.isoformat(timespec='seconds')} CYCLE={cycle_no} "
                        f"REQUEST=MARKET RACE={failed_race[0]}-{failed_race[1]} "
                        f"ATTEMPTS=4 ERROR={failure}",
                        flush=True,
                    )
                    print(
                        f"SUMMARY TR={now.isoformat(timespec='seconds')} "
                        f"TOTAL_RACES={raw_race_count} TR_TRACKED={race_count} "
                        f"NEXT=YOK NEXT_MIN=YOK WRITTEN_THIS_CYCLE={loop_written} NET_FAIL=1",
                        flush=True,
                    )
                    if time.monotonic() - last_push >= PUSH_INTERVAL_SECONDS:
                        if not push_data(data_dir, jsonl_path, heartbeat_path, result_path, target, schedules):
                            raise CollectorError("GIT_PUSH_FAILED")
                        last_push = time.monotonic()
                    wait = max(0.0, POLL_SECONDS - (time.monotonic() - cycle_start))
                    time.sleep(wait)
                    continue

                last_times = [race_datetime(target, item.get("post_time")) for item in schedules.values() if item.get("post_time")]
                last_times = [item for item in last_times if item is not None]
                next_race = min(timestamps, key=lambda item: item[0]) if timestamps else None
                if next_race:
                    next_name = f"{next_race[1][0]}-{next_race[1][1]}"
                    next_minutes = round(next_race[0] / 60, 2)
                else:
                    next_name = None
                    next_minutes = None
                heartbeat.update(
                    updated_at_tr=datetime.now(TZ).isoformat(),
                    cycles=cycle_no,
                    status="RUNNING",
                    race_count=race_count,
                    next_race=next_name,
                    next_minutes=next_minutes,
                    written_buckets=written_total,
                    last_cycle_written=loop_written,
                )
                write_heartbeat(heartbeat_path, heartbeat)
                print(
                    f"SUMMARY TR={datetime.now(TZ).isoformat(timespec='seconds')} "
                    f"TOTAL_RACES={raw_race_count} TR_TRACKED={race_count} "
                    f"NEXT={next_name or 'YOK'} "
                    f"NEXT_MIN={next_minutes if next_minutes is not None else 'YOK'} "
                    f"WRITTEN_THIS_CYCLE={loop_written}",
                    flush=True,
                )

                if last_times and datetime.now(TZ) >= max(last_times):
                    end_reason = "LAST_RACE_STARTED"
                    break

            elapsed = time.monotonic() - started
            if elapsed >= MAX_RUNTIME_SECONDS:
                end_reason = "MAX_RUNTIME_340M"
                break
            if time.monotonic() - last_push >= PUSH_INTERVAL_SECONDS:
                if not push_data(data_dir, jsonl_path, heartbeat_path, result_path, target, schedules):
                    raise CollectorError("GIT_PUSH_FAILED")
                last_push = time.monotonic()
            wait = max(0.0, POLL_SECONDS - (time.monotonic() - cycle_start))
            time.sleep(wait)
    except CollectorError as exc:
        end_reason = str(exc)
        heartbeat.update(status="ERROR", error=end_reason)
        write_heartbeat(heartbeat_path, heartbeat)
        print(f"STOP TR={datetime.now(TZ).isoformat(timespec='seconds')} reason={end_reason}", flush=True)
    finally:
        heartbeat.update(
            updated_at_tr=datetime.now(TZ).isoformat(),
            status="ERROR" if end_reason not in {"RUNNING", "RUNS_EMPTY", "LAST_RACE_STARTED", "MAX_RUNTIME_340M"} else "FINISHED",
            written_buckets=written_total,
            end_reason=end_reason,
        )
        write_heartbeat(heartbeat_path, heartbeat)
        final_push_ok = push_data(data_dir, jsonl_path, heartbeat_path, result_path, target, schedules)
        if not final_push_ok and end_reason in {"RUNS_EMPTY", "LAST_RACE_STARTED", "MAX_RUNTIME_340M"}:
            end_reason = "GIT_PUSH_FAILED"
        print(
            f"END TR={datetime.now(TZ).isoformat(timespec='seconds')} "
            f"reason={end_reason} cycles={cycle_no} written={written_total}",
            flush=True,
        )
    if final_push_ok and end_reason == "MAX_RUNTIME_340M":
        dispatch_chain_if_needed(target, schedules, end_reason)
    if end_reason not in {"RUNS_EMPTY", "LAST_RACE_STARTED", "MAX_RUNTIME_340M"}:
        raise CollectorError(end_reason)
    if not final_push_ok:
        raise CollectorError("GIT_PUSH_FAILED")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Collect pre-race snapshots until the final race starts.")
    parser.add_argument("--data-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        return collect_loop(args.data_dir)
    except CollectorError as exc:
        print(f"FATAL TR={datetime.now(TZ).isoformat(timespec='seconds')} reason={exc}", file=sys.stderr, flush=True)
        return 1
    except Exception as exc:
        print(
            f"FATAL TR={datetime.now(TZ).isoformat(timespec='seconds')} reason=UNEXPECTED:{type(exc).__name__}",
            file=sys.stderr,
            flush=True,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
