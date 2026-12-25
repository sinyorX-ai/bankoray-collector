from __future__ import annotations

"""Long-running, append-only TJK market collector for GitHub Actions.

The private data repository is the only destination. This program never opens
SQLite and does not import or depend on the PC collector or model code.
"""

import argparse
import csv
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import unicodedata
from datetime import date, datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlparse
from urllib.request import Request, urlopen
from urllib.robotparser import RobotFileParser
from zoneinfo import ZoneInfo

from daily_report import append_result_observation, explicit_result_urls, regenerate_report
import live_analysis

TZ = ZoneInfo("Europe/Istanbul")
USER_AGENT = "BANKORAY-GHA-Collector/1.0 (automated race-market data collection)"
VERSION = "gha-jsonl-v4"
BUCKET_OFFSETS = {f"T-{minute}": minute * 60 for minute in range(30, -1, -1)}
BUCKET_TOLERANCE_SECONDS = 30
RESULT_GRACE_MINUTES = 45
POLL_SECONDS = 60
# One chain link runs 5.5 h; the job timeout (360 min) leaves room for setup and the final push.
MAX_RUNTIME_SECONDS = 330 * 60
MAX_RUNTIME_REASON = "MAX_RUNTIME_330M"
PUSH_INTERVAL_SECONDS = 10 * 60
MIN_REQUEST_INTERVAL_SECONDS = 1.0
# Collection window from the official program: first post - 60 min .. last post + 45 min.
WINDOW_LEAD_SECONDS = 60 * 60
WINDOW_TAIL_SECONDS = RESULT_GRACE_MINUTES * 60
EARLY_START_BUFFER_SECONDS = WINDOW_LEAD_SECONDS
# A run that starts before this TR hour (a late cron from the previous day) and cannot reach
# the window within its runtime exits without chaining; the 10:00 TR cron covers the day.
DAILY_START_HOUR_TR = 9
# A market payload whose generation time (timestamp - timestampDiff) is older than this is stale.
STALE_PAYLOAD_SECONDS = 120
MAX_DAILY_CHAIN_LINKS = 5
DONE_REASONS = {"RUNS_EMPTY", "LAST_RACE_STARTED", "WINDOW_END", "BEFORE_DAILY_START"}
OK_REASONS = DONE_REASONS | {MAX_RUNTIME_REASON}
NO_CHAIN_PREFIXES = ("CONFIG_INVALID", "SOURCE_HOST_NOT_ALLOWED", "ROBOTS_", "HTTP_403", "URL_REJECTED",
                     "CROSS_HOST_REDIRECT_REJECTED", "CHECKSUM_DATE_MISMATCH")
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
# Named races put the race name before the time: "5. Kosu :  H.BASRİ KARABUCAK KOŞUSU 17.00;G 3; ..."
RACE_HEADER = re.compile(
    r"^\s*(\d+)\s*\.\s*Ko(?:ş|s)u\s*:\s*(?:[^;]*?\s)?(\d{1,2}[.:]\d{2})\s*(?:;|$)",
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
    if (parsed.hostname or "").lower() not in {
        "medya-cdn.tjk.org", "vhs-medya.tjk.org", "vhs-medya-cdn.tjk.org"
    }:
        raise CollectorError(f"SOURCE_HOST_NOT_ALLOWED:{name}")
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
    starts: list[tuple[str, int]] = []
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
        normalized_cells = [normalize(cell) for cell in cells]
        if race_no is not None:
            for cell in normalized_cells:
                marker = re.search(r"([12])\.\s*6'?LI GANYAN\s*BU KOSUDAN BASLAR", cell)
                if marker:
                    starts.append((f"{marker.group(1)}.6LI", race_no))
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
        at_no = int(at_no_raw)
        key = (track_key, race_no)
        record = races.setdefault(key, {
            "track_key": track_key, "race_no": race_no, "post_time": post_time,
            "at_nos": set(), "runners": {}, "sixli_groups": [],
        })
        if record["post_time"] != post_time:
            raise CollectorError("PROGRAM_TIME_CONFLICT")
        name = row[1].strip() if len(row) > 1 else ""
        agf = live_analysis.parse_agf_percent(row[10] if len(row) > 10 else None)
        record["at_nos"].add(at_no)
        record["runners"][at_no] = {
            "name": name, "agf_pct": agf,
            "withdrawn": bool(re.search(r"\(\s*K\s*\)|KOSMAZ", normalize(name))),
        }
    for group, start_race in starts:
        for race in range(start_race, start_race + 6):
            record = races.get((track_key, race))
            if record:
                record["sixli_groups"].append(group)
                record["sixli_first_leg"] = race == start_race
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
    if seconds_to_start is None or seconds_to_start < 0:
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


def day_window(target: date, schedules: dict) -> tuple[datetime, datetime] | None:
    """TR window from the official program: first post - 60 min, last post + 45 min."""
    posts = [race_datetime(target, item.get("post_time")) for item in schedules.values()
             if item.get("post_time")]
    posts = [post for post in posts if post is not None]
    if not posts:
        return None
    return (min(posts) - timedelta(seconds=WINDOW_LEAD_SECONDS),
            max(posts) + timedelta(seconds=WINDOW_TAIL_SECONDS))


def epoch_to_tr(value: object) -> datetime | None:
    """Market payload timestamps are UTC epoch seconds (or ms); return an aware TR datetime."""
    if isinstance(value, bool) or value is None:
        return None
    try:
        seconds = float(str(value).strip())
    except ValueError:
        return None
    if seconds > 1e12:
        seconds /= 1000.0
    if not 1e9 < seconds < 4e9:
        return None
    return datetime.fromtimestamp(seconds, timezone.utc).astimezone(TZ)


def http_date_to_tr(value: object) -> str | None:
    from email.utils import parsedate_to_datetime
    try:
        parsed = parsedate_to_datetime(str(value))
    except (TypeError, ValueError, IndexError):
        return None
    if parsed is None or parsed.tzinfo is None:
        return None
    return parsed.astimezone(TZ).isoformat()


def official_seconds_to_start(target: date, schedule: dict | None, now: datetime) -> float | None:
    """Seconds until the official program post time (TR); never derived from the payload."""
    post = race_datetime(target, schedule.get("post_time")) if schedule and schedule.get("post_time") else None
    return None if post is None else (post - now).total_seconds()


def payload_freshness(source_timestamp: object, diff: float | None,
                      now: datetime) -> tuple[str, float | None, datetime | None]:
    """A payload was generated at timestamp - timestampDiff; once a race starts the CDN keeps
    serving the frozen payload, so its age grows while timestampDiff stays constant."""
    stamp = epoch_to_tr(source_timestamp)
    if stamp is None or diff is None:
        return "PAYLOAD_TIME_UNKNOWN", None, None
    generated = stamp - timedelta(seconds=diff)
    age = (now - generated).total_seconds()
    if abs(age) > STALE_PAYLOAD_SECONDS:
        return "STALE_PAYLOAD", age, generated
    return "FRESH", age, generated


POOL_LABELS = {
    "IKILI": "ikili", "SIRALI IKILI": "sirali_ikili",
    "CIFTE": "cifte", "UCLU BAHIS": "uclu",
    "GANYAN": "ganyan", "PLASE": "plase",
}
# Equipment/apprentice tags appended to horse names in program and result CSVs.
NAME_TAGS = {"KG", "DB", "SK", "K", "GKR", "SKG", "OG", "KMR", "T", "BB", "YP", "DS", "AP", "GK", "ST"}


def parse_pair_pools(meta: dict) -> dict:
    pools = {}
    for item in meta.get("bahisler") or []:
        if not isinstance(item, dict):
            continue
        label = re.sub(r"^\d+\s*\.?\s*", "", normalize(item.get("B")))
        name = POOL_LABELS.get(" ".join(label.split()))
        prices = item.get("muhtemeller")
        if name in {"ikili", "sirali_ikili", "cifte"} and isinstance(prices, list):
            pools.setdefault(name, []).extend(
                entry for entry in prices if isinstance(entry, dict)
            )
    return pools


PAYOUT_CELL = re.compile(
    r"^\s*(SIRALI\s+IKILI|IKILI|(?:\d+\s*\.?\s*)?CIFTE|UCLU\s+BAHIS|GANYAN|PLASE)"
    r"\s*\(([^)]+)\)\s*[:=]?\s*([\d.]+,\d{2}|\d+(?:\.\d{2})?)",
    re.IGNORECASE,
)
# "GANYAN(2) :3,80 TL, \u0130K\u0130L\u0130(2/5) :18,15 TL, \u00dc\u00c7L\u00dc BAH\u0130S(2/5/6) :1.475,20 TL" is one cell.
PAYOUT_SPLIT = re.compile(r",\s+(?=[^\d\s])")


def horse_name_key(raw: object) -> str:
    text = re.sub(r"\(.*?\)", " ", normalize(raw))
    tokens = re.findall(r"[A-Z0-9']+", text)
    while len(tokens) > 1 and tokens[-1] in NAME_TAGS:
        tokens.pop()
    return " ".join(tokens)


def decimal_or_none(raw: object) -> float | None:
    try:
        value = float(str(raw).strip().replace(".", "").replace(",", ".")) if "," in str(raw) \
            else float(str(raw).strip())
    except ValueError:
        return None
    return value if value > 0 else None


def official_result_rows(body: bytes, target: date, track: str, program: dict | None = None) -> list[dict]:
    """Parse the official medya-cdn GunlukYarisSonuclari CSV.

    Verified format (04/12/2026 Antalya, \u0130zmir): first line "<City>;(N. Yar\u0131\u015f G\u00fcn\u00fc);dd/mm/yyyy";
    per race a "N. Kosu : HH.MM" header, an "At No;At \u0130smi;...;Derece;Ganyan;Fark" table whose
    rows are in finishing order (first column = finishing position, not the program number),
    and one payout cell. The program number comes from the official program CSV by horse
    name and is cross-checked against the GANYAN(n) payout of the winner.
    """
    try:
        decoded = body.decode("utf-8-sig")
    except UnicodeDecodeError:
        decoded = body.decode("cp1254")
    lines = decoded.splitlines()
    if not lines:
        return []
    head = next(csv.reader([lines[0]], delimiter=";"))
    if len(head) < 3 or parse_date(head[2]) != target.isoformat():
        return []
    if not any(normalize(city) == normalize(head[0]) for city in HIPODROMES[track]):
        return []

    names_by_race: dict[int, dict[str, int]] = {}
    for (program_track, race_no), item in (program or {}).items():
        if program_track == track:
            names_by_race[race_no] = {horse_name_key(v.get("name")): int(n)
                                      for n, v in item.get("runners", {}).items()}

    rows = []
    race = None
    columns: dict[str, int] | None = None
    for cells in csv.reader(lines[1:], delimiter=";"):
        if not cells:
            continue
        first = cells[0].strip()
        header = RACE_HEADER.match(first.lstrip("\ufeff"))
        if header:
            race = int(header[1])
            columns = None
            continue
        if race is None:
            continue
        labels = [normalize(cell) for cell in cells]
        if "AT NO" in labels and ("AT ISMI" in labels or "AT ADI" in labels):
            columns = {"name": labels.index("AT ISMI") if "AT ISMI" in labels else labels.index("AT ADI")}
            for key, label in (("ganyan", "GANYAN"), ("time", "DERECE"), ("margin", "FARK")):
                if label in labels:
                    columns[key] = labels.index(label)
            continue
        if columns is not None and first.isdecimal():
            withdrawn = any("KOSMAZ" in label or "KOSMADI" in label for label in labels)
            cell = lambda key: cells[columns[key]].strip() if key in columns and columns[key] < len(cells) else ""
            name = cell("name")
            at_no = names_by_race.get(race, {}).get(horse_name_key(name))
            if withdrawn:
                # Declared but did not run: kept as a fact of its own, never as a finishing position.
                rows.append({"kosu_no": race, "at_no": at_no, "finish_order": None, "horse_name": name,
                             "finish_time": None, "result_status": "NON_RUNNER",
                             "at_no_source": "PROGRAM_NAME_JOIN" if at_no is not None else None})
                continue
            rows.append({"kosu_no": race, "at_no": at_no, "finish_order": int(first),
                         "horse_name": name, "finish_time": cell("time") or None,
                         "result_status": "PARSED" if at_no is not None else "AT_NO_UNRESOLVED",
                         "at_no_source": "PROGRAM_NAME_JOIN" if at_no is not None else None,
                         "ganyan_final": decimal_or_none(cell("ganyan")),
                         "margin_to_next": cell("margin") or None,
                         "untimed": normalize(cell("time")).startswith("DERECESIZ")})
            continue
        for cell_text in cells:
            # "[(10)SİNDELHÖYÜK,(7)İNEGÖL,] eküridir.GANYAN(4) :11,70 TL, ..." -> drop the stable note.
            text = re.sub(r"^.*EKURIDIR\.\s*", "", normalize(cell_text))
            for piece in PAYOUT_SPLIT.split(text):
                match = PAYOUT_CELL.match(piece)
                if match is None:
                    continue
                label = re.sub(r"^\d+\s*\.?\s*", "", " ".join(match[1].split()))
                amount = match[3]
                if "," in amount:
                    amount = amount.replace(".", "").replace(",", ".")
                rows.append({"kosu_no": race, "result_status": "PAYOUT",
                             "pool": POOL_LABELS[label], "combination": match[2],
                             "payout": amount, "official_label": piece.strip()})

    # The file numbers its rows 1, 2, 3 even when two horses dead-heat ("At Ba\u015f\u0131" in Fark, equal
    # times): both share the better position and the next horse keeps its own number (1, 1, 3).
    placed = [row for row in rows if row.get("finish_order") is not None]
    for above, below in zip(placed, placed[1:]):
        if (above["kosu_no"] == below["kosu_no"] and above["finish_time"] == below["finish_time"]
                and re.sub(r"\s+", "", normalize(above["margin_to_next"])) == "ATBASI"):
            below["finish_order"] = above["finish_order"]
            above["dead_heat"] = below["dead_heat"] = True

    # Cross-check: the winner's program number must equal the GANYAN(n) payout number.
    for race_no in sorted({row["kosu_no"] for row in rows}):
        ganyan = [row["combination"].strip() for row in rows
                  if row["kosu_no"] == race_no and row.get("pool") == "ganyan"]
        winners = [row for row in rows if row["kosu_no"] == race_no and row.get("finish_order") == 1]
        if not ganyan or not winners or not all(number.isdigit() for number in ganyan):
            continue
        paid = {int(number) for number in ganyan}
        for winner in winners:
            if winner["at_no"] is None and len(paid) == 1:
                winner.update(at_no=min(paid), result_status="PARSED", at_no_source="GANYAN_PAYOUT")
            elif winner["at_no"] not in paid:
                for row in rows:
                    if row["kosu_no"] == race_no and row.get("finish_order") is not None:
                        row["result_status"] = "AT_NO_MISMATCH"
    return rows


def collect_official_results(program_base, target, schedules, path, seen, next_probe):
    now = datetime.now(TZ)
    tracks = sorted({track for (track, _), race in schedules.items()
                     if (post := race_datetime(target, race.get("post_time"))) and post <= now})
    for track in tracks:
        if time.monotonic() < next_probe.get(track, 0):
            continue
        next_probe[track] = time.monotonic() + PUSH_INTERVAL_SECONDS
        for city in HIPODROMES[track]:
            url = csv_url(program_base, target, city).replace(
                "GunlukYarisProgrami", "GunlukYarisSonuclari"
            )
            try:
                status, body, _ = get_bytes(url)
                if status == 404:
                    continue
                if status != 200:
                    print(f"RESULT_CSV TRACK={track} HTTP={status}", flush=True)
                    break
                rows = official_result_rows(body, target, track, schedules)
            except (CollectorError, UnicodeError, csv.Error) as exc:
                print(f"RESULT_CSV TRACK={track} ERROR={type(exc).__name__}", flush=True)
                break
            if not any(row.get("result_status") == "PARSED" for row in rows):
                print(f"RESULT_CSV TRACK={track} STATUS=FORMAT_UNVERIFIED ROWS={len(rows)}", flush=True)
                continue
            digest = hashlib.sha256(body).hexdigest()
            if (track, digest) in seen:
                break
            with path.open("a", encoding="utf-8", newline="\n") as output:
                for row in rows:
                    row.update(date=target.isoformat(), hipodrom_key=track, source="MEDYA_CDN_CSV",
                               source_url=url, csv_sha256=digest, observed_at_tr=now.isoformat())
                    output.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
            seen.add((track, digest))
            print(f"RESULT_CSV TRACK={track} STATUS=PARSED ROWS={len(rows)}", flush=True)
            break


def parse_ganyan(raw: dict, scratched: set[int] | None = None) -> dict[int, dict] | None:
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
    withdrawals: set[int] = set()
    for entry in item["muhtemeller"]:
        if not isinstance(entry, dict) or "S1" not in entry or "G" not in entry:
            return None
        try:
            at_no = int(str(entry["S1"]).strip())
            if at_no <= 0 or at_no in values or at_no in withdrawals:
                return None
            price = "" if entry["G"] is None else str(entry["G"]).strip()
            if price.upper() in {"(K)", "K", "-", ""}:
                withdrawals.add(at_no)
                continue
            odds = float(price.replace(",", "."))
        except (TypeError, ValueError):
            return None
        if at_no <= 0 or not 1.0 < odds < 10000.0 or at_no in values:
            return None
        fav = entry.get("A")
        values[at_no] = {"ganyan": odds, "favori": fav if isinstance(fav, bool) else None}
    if scratched is not None:
        scratched.update(withdrawals)
    return values or ({} if withdrawals else None)


def log_skip(race_key, bucket: str, reason: str, details: str = "", logged=None) -> None:
    signature = (race_key, bucket, reason)
    if logged is not None:
        if signature in logged:
            return
        logged.add(signature)
    suffix = f" {details}" if details else ""
    print(f"SKIP TR={datetime.now(TZ).isoformat(timespec='seconds')} "
          f"RACE={race_key[0]}-{race_key[1]} BUCKET={bucket} REASON={reason}{suffix}", flush=True)


def chain_wanted(target: date, schedules: dict, end_reason: str, now: datetime) -> str | None:
    """Return None when the next link should be dispatched, else the reason not to."""
    if end_reason in DONE_REASONS:
        return "DAY_DONE"
    if end_reason.startswith(NO_CHAIN_PREFIXES):
        return "NON_RETRYABLE"
    window = day_window(target, schedules)
    if window is None:
        return "NO_PROGRAM"
    if now >= window[1]:
        return "WINDOW_ENDED"
    return None


def dispatch_chain_if_needed(target: date, schedules: dict, end_reason: str) -> None:
    now = datetime.now(TZ)
    blocked = chain_wanted(target, schedules, end_reason, now)
    if blocked:
        print(f"CHAIN TR={now.isoformat(timespec='seconds')} result={blocked} end_reason={end_reason}",
              flush=True)
        return
    pending = []
    for key, schedule in schedules.items():
        post_time = schedule.get("post_time")
        when = race_datetime(target, post_time) if post_time else None
        if when and when > now:
            pending.append((key, when))
    pending.sort(key=lambda item: item[1])
    if not (os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")):
        raise CollectorError("CHAIN_TOKEN_MISSING")
    try:
        listed = subprocess.run(["gh", "run", "list", "--workflow", "collect.yml", "--limit", "100",
                                 "--json", "displayTitle,status,databaseId"], capture_output=True, text=True,
                                encoding="utf-8", errors="replace", check=False)
    except OSError as exc:
        raise CollectorError(f"CHAIN_GH_UNAVAILABLE:{type(exc).__name__}") from None
    if listed.returncode:
        raise CollectorError(f"CHAIN_RUN_LIST_FAILED:{listed.stderr.strip()[:200]}")
    try:
        runs = json.loads(listed.stdout)
    except json.JSONDecodeError:
        raise CollectorError("CHAIN_RUN_LIST_INVALID_JSON") from None
    # The concurrency group keeps one pending run; a newer pending run cancels the older one.
    # If another run (backup cron or chain link) is already waiting, it will continue the day.
    own_id = os.environ.get("GITHUB_RUN_ID", "")
    waiting = [row for row in runs if isinstance(row, dict)
               and row.get("status") in {"queued", "pending", "waiting", "requested"}
               and str(row.get("databaseId")) != own_id]
    if waiting:
        print(f"CHAIN TR={now.isoformat(timespec='seconds')} result=PENDING_RUN_EXISTS "
              f"run_id={waiting[0].get('databaseId')} end_reason={end_reason}", flush=True)
        return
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
    first = f"{pending[0][0][0]}-{pending[0][0][1]}" if pending else "YOK"
    print(f"CHAIN TR={datetime.now(TZ).isoformat(timespec='seconds')} result=DISPATCHED "
          f"date={target.isoformat()} depth={depth} unstarted={len(pending)} "
          f"first={first} end_reason={end_reason}", flush=True)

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


def existing_payload_ids(path: Path) -> dict[tuple[str, int], str]:
    """Last written payload generation time per race, so one payload never fills two buckets."""
    last: dict[tuple[str, int], str] = {}
    for item in live_analysis.read_jsonl(path):
        generated = item.get("payload_generated_at_tr")
        try:
            if generated:
                last[(str(item["hipodrom_key"]), int(item["kosu_no"]))] = str(generated)
        except (KeyError, TypeError, ValueError):
            continue
    return last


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
    signal_path = data_dir / "signals" / f"{target.isoformat()}.jsonl"
    paper_path = data_dir / "rapor" / "KAGIT_TAKIP.md"
    live_analysis.render_paper_report(signal_path, paper_path, target, schedules)
    candidates = (jsonl_path, heartbeat_path, result_path, report_path, signal_path, paper_path)
    paths = [path.relative_to(data_dir).as_posix() for path in candidates if path.is_file()]
    if not paths:
        return True
    added = git_run(data_dir, ["add", "--all", "--", *paths])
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
    # A rebase writes commits too, so it needs the same author as the commit above.
    rebase = git_run(data_dir, [
        "-c", "user.name=github-actions[bot]",
        "-c", "user.email=41898282+github-actions[bot]@users.noreply.github.com",
        "pull", "--rebase", "origin", "main",
    ])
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
    last_payload = existing_payload_ids(jsonl_path)
    signal_path = data_dir / "signals" / f"{target.isoformat()}.jsonl"
    paper_path = data_dir / "rapor" / "KAGIT_TAKIP.md"
    signal_path.parent.mkdir(parents=True, exist_ok=True)
    signal_path.touch(exist_ok=True)
    signal_rows = live_analysis.read_jsonl(signal_path)
    frozen_groups = {(r.get("hipodrom_key"), r.get("group")) for r in signal_rows if r.get("kind") == "AGF_FREEZE"}
    sent_notifications = {r.get("event_key") for r in signal_rows if r.get("kind") == "NOTIFICATION_SENT"}
    paper_signal_keys = {r.get("event_key") for r in signal_rows if r.get("kind") == "PAPER_SIGNAL"}
    previous_odds = {}
    for saved in signal_rows:
        if saved.get("kind") == "MARKET_SAMPLE" and isinstance(saved.get("odds"), dict):
            try:
                previous_odds[(saved["hipodrom_key"], int(saved["kosu_no"]))] = {
                    int(k): float(v) for k, v in saved["odds"].items() if v is not None
                }
            except (TypeError, ValueError, KeyError):
                pass
    started = time.monotonic()
    last_push = started
    written_total = 0
    cycle_no = 0
    end_reason = "RUNNING"
    schedules: dict[tuple[str, int], dict] = {}
    logged_skips: set[tuple[tuple[str, int], str, str]] = set()
    last_program_probe = 0.0
    probe_keys = {(track, 0) for track in HIPODROMES}
    schedules.update(with_network_retries(
        "official-program.csv", lambda: load_program_for_keys(program_base, target, probe_keys)
    ))
    frozen_snapshots = {}
    for saved in signal_rows:
        if saved.get("kind") == "AGF_FREEZE":
            frozen_snapshots[(saved.get("hipodrom_key"), saved.get("group"))] = saved.get("races", {})
    for (track, race_no), item in schedules.items():
        for group in item.get("sixli_groups", []):
            frozen = frozen_snapshots.get((track, group), {}).get(str(race_no))
            if frozen is not None:
                item["frozen_agf"] = frozen
    last_program_probe = time.monotonic()
    window = day_window(target, schedules)
    print(f"PROGRAM TR={datetime.now(TZ).isoformat(timespec='seconds')} OFFICIAL_RACES={len(schedules)} "
          f"WINDOW_START={window[0].isoformat() if window else 'YOK'} "
          f"WINDOW_END={window[1].isoformat() if window else 'YOK'}", flush=True)
    heartbeat = {
        "source": "GHA_COLLECTOR",
        "date": target.isoformat(),
        "collector_version": VERSION,
        "started_at_tr": datetime.now(TZ).isoformat(),
        "updated_at_tr": datetime.now(TZ).isoformat(),
        "window_start_tr": window[0].isoformat() if window else None,
        "window_end_tr": window[1].isoformat() if window else None,
        "chain_depth": os.environ.get("CHAIN_DEPTH") or "0",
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
    seen_results = {(row.get("hipodrom_key"), row["csv_sha256"])
                    for row in live_analysis.read_jsonl(result_path) if row.get("csv_sha256")}
    next_result_probe = {}

    try:
        while True:
            if time.monotonic() - started >= MAX_RUNTIME_SECONDS:
                end_reason = MAX_RUNTIME_REASON
                break
            now = datetime.now(TZ)
            window = day_window(target, schedules)
            if window:
                heartbeat.update(window_start_tr=window[0].isoformat(), window_end_tr=window[1].isoformat())
            if window and now >= window[1]:
                collect_official_results(program_base, target, schedules, result_path,
                                         seen_results, {})
                end_reason = "WINDOW_END"
                break
            runtime_left = MAX_RUNTIME_SECONDS - (time.monotonic() - started)
            if (window and now.hour < DAILY_START_HOUR_TR and now < window[0]
                    and (window[0] - now).total_seconds() > runtime_left):
                end_reason = "BEFORE_DAILY_START"
                break
            cycle_start = time.monotonic()
            cycle_no += 1
            loop_written = 0
            heartbeat.pop("error", None)
            collect_official_results(program_base, target, schedules, result_path,
                                     seen_results, next_result_probe)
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
                due_groups = []
                for key, schedule in schedules.items():
                    for group in schedule.get("sixli_groups", []):
                        first = next((item for (candidate_track, _), item in schedules.items()
                                      if candidate_track == key[0] and group in item.get("sixli_groups", [])
                                      and item.get("sixli_first_leg")), None)
                        when = race_datetime(target, first.get("post_time")) if first else None
                        if (key[0], group) not in frozen_groups and when and now >= when:
                            due_groups.append((group, key[0]))
                if due_groups:
                    refreshed = load_program_for_keys(
                        program_base, target, {(track, 0) for _, track in due_groups}
                    )
                    schedules.update(refreshed)
                    for group, track in sorted(set(due_groups)):
                        group_races = {}
                        fresh_track_keys = {race_track for race_track, _ in refreshed}
                        fresh_schedule = refreshed if track in fresh_track_keys else {}
                        for (race_track, race_no), item in fresh_schedule.items():
                            if race_track == track and group in item.get("sixli_groups", []):
                                group_races[str(race_no)] = {
                                    str(n): v.get("agf_pct") for n, v in item.get("runners", {}).items()
                                }
                        freeze = {"kind": "AGF_FREEZE", "source": "media-cdn-program-csv",
                                  "group": group, "hipodrom_key": track,
                                  "frozen_at_tr": datetime.now(TZ).isoformat(),
                                  "first_leg_post_time": next((x.get("post_time") for (t, _), x in schedules.items()
                                      if t == track and x.get("sixli_first_leg")
                                      and group in x.get("sixli_groups", [])), None),
                                  "races": group_races}
                        live_analysis.append_jsonl(signal_path, freeze)
                        frozen_groups.add((track, group))
                        for (race_track, race_no), item in schedules.items():
                            if race_track == track and group in item.get("sixli_groups", []):
                                item["frozen_agf"] = group_races.get(str(race_no), {})
                        print(f"AGF_FREEZE TR={freeze['frozen_at_tr']} GROUP={group} "
                              f"RACES={len(group_races)} SOURCE=media-cdn-program-csv", flush=True)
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
                    end_reason = MAX_RUNTIME_REASON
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
                    if os.environ.get("NTFY_TOPIC", "").strip():
                        for result_row in live_analysis.read_jsonl(result_path):
                            if result_row.get("result_status") != "PARSED":
                                continue
                            if not result_row.get("hipodrom_key") or not result_row.get("kosu_no"):
                                continue
                            result_key = (f"{target.isoformat()}:{result_row['hipodrom_key']}:"
                                          f"{result_row['kosu_no']}:RESULT")
                            if result_key in sent_notifications:
                                continue
                            try:
                                live_analysis.ntfy_publish(
                                    os.environ["NTFY_TOPIC"],
                                    f"SONUÇ | {result_row['hipodrom_key']} K{result_row['kosu_no']} "
                                    f"| sonuç ayrıştırıldı; kağıt takip güncellenecek."
                                )
                                live_analysis.append_jsonl(signal_path, {
                                    "kind": "NOTIFICATION_SENT", "event_key": result_key,
                                    "event": "RESULT", "sent_at_tr": datetime.now(TZ).isoformat(),
                                })
                                sent_notifications.add(result_key)
                            except Exception as exc:
                                print(f"NTFY_FAIL TR={datetime.now(TZ).isoformat(timespec='seconds')} "
                                      f"EVENT=RESULT ERROR={type(exc).__name__}", flush=True)
                live_analysis.sync_paper_results(result_path, signal_path, target)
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
                        end_reason = MAX_RUNTIME_REASON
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
                        end_reason = MAX_RUNTIME_REASON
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
                due_groups = []
                for race_key, schedule in schedules.items():
                    for group in schedule.get("sixli_groups", []):
                        first = next((item for (candidate_track, _), item in schedules.items()
                                      if candidate_track == race_key[0] and group in item.get("sixli_groups", [])
                                      and item.get("sixli_first_leg")), None)
                        when = race_datetime(target, first.get("post_time")) if first else None
                        if (race_key[0], group) not in frozen_groups and when and now >= when:
                            due_groups.append((group, race_key[0]))
                if due_groups:
                    tracks_to_refresh = {track for _, track in due_groups}
                    refreshed = load_program_for_keys(
                        program_base, target, {(track, 0) for track in tracks_to_refresh}
                    )
                    schedules.update(refreshed)
                    for group, track in sorted(set(due_groups)):
                        group_races = {}
                        fresh_track_keys = {race_track for race_track, _ in refreshed}
                        fresh_schedule = refreshed if track in fresh_track_keys else {}
                        for (race_track, race_no), item in fresh_schedule.items():
                            if race_track == track and group in item.get("sixli_groups", []):
                                group_races[str(race_no)] = {
                                    str(n): v.get("agf_pct") for n, v in item.get("runners", {}).items()
                                }
                        freeze = {"kind": "AGF_FREEZE", "source": "media-cdn-program-csv",
                                  "group": group, "hipodrom_key": track,
                                  "frozen_at_tr": datetime.now(TZ).isoformat(),
                                  "first_leg_post_time": next((x.get("post_time") for (t, _), x in schedules.items()
                                      if t == track and x.get("sixli_first_leg")
                                      and group in x.get("sixli_groups", [])), None),
                                  "races": group_races}
                        live_analysis.append_jsonl(signal_path, freeze)
                        frozen_groups.add((track, group))
                        for (race_track, race_no), item in schedules.items():
                            if race_track == track and group in item.get("sixli_groups", []):
                                item["frozen_agf"] = group_races.get(str(race_no), {})
                        print(f"AGF_FREEZE TR={freeze['frozen_at_tr']} GROUP={group} "
                              f"RACES={len(group_races)} SOURCE=media-cdn-program-csv", flush=True)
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
                            end_reason = MAX_RUNTIME_REASON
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
                    # Bucket timing comes only from the official program post time (TR).
                    planned = official_seconds_to_start(target, schedule, datetime.now(TZ))
                    if planned is None:
                        log_skip(race_key, "UNKNOWN", "PROGRAM_TIME_MISSING", logged=logged_skips)
                        continue
                    if planned < -120:
                        log_skip(race_key, "NONE", "POST_TIME_PASSED", "OFFICIAL_PROGRAM", logged_skips)
                        continue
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
                            failed = choose_bucket(planned)
                            nearest = nearest_bucket(planned)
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
                                failed = choose_bucket(planned)
                                nearest = nearest_bucket(planned)
                                log_skip(race_key, failed[0] if failed else (nearest[0] if nearest else "UNKNOWN"),
                                         "MARKET_REQUEST_FAILED", f"ERROR={message}", logged_skips)
                                raise
                        if status == 403:
                            failed = choose_bucket(planned)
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
                    fetched_at = datetime.now(TZ)
                    seconds = official_seconds_to_start(target, schedule, fetched_at)
                    if race_raw is not None:
                        freshness, payload_age, payload_generated = payload_freshness(
                            market_meta.get("timestamp"), diff, fetched_at)
                    else:
                        freshness, payload_age, payload_generated = "NO_PAYLOAD", None, None
                    print(f"RACE TR={fetched_at.isoformat(timespec='seconds')} "
                          f"RACE={race_key[0]}-{race_key[1]} HTTP={status} "
                          f"timestampDiff={json.dumps(raw_diff, ensure_ascii=False)} diff_seconds={diff} "
                          f"official_seconds={round(seconds)} payload={freshness} "
                          f"payload_age={round(payload_age) if payload_age is not None else 'YOK'}",
                          flush=True)
                    if seconds < -120:
                        log_skip(race_key, "NONE", "POST_TIME_PASSED", "OFFICIAL_PROGRAM", logged_skips)
                        continue
                    if seconds >= 0:
                        timestamps.append((seconds, race_key, raw_diff))
                    if freshness in {"STALE_PAYLOAD", "PAYLOAD_TIME_UNKNOWN"}:
                        nearest = nearest_bucket(seconds)
                        log_skip(race_key, nearest[0] if nearest else "NONE", freshness,
                                 f"PAYLOAD_AGE={round(payload_age) if payload_age is not None else 'YOK'}",
                                 logged_skips)
                        continue
                    scratched = set()
                    market = parse_ganyan(race_raw, scratched) if race_raw is not None else None
                    schedule = schedules.get(race_key) or {}
                    odds_now = {int(n): float(v["ganyan"]) for n, v in (market or {}).items()
                                if v.get("ganyan") is not None}
                    frozen_agf = {int(n): live_analysis.parse_agf_percent(v)
                                  for n, v in (schedule.get("frozen_agf") or {}).items()}
                    withdrawn = {int(n) for n, v in schedule.get("runners", {}).items()
                                 if v.get("withdrawn")}
                    prior = previous_odds.get(race_key)
                    suspicious = live_analysis.detect_suspicious_withdrawals(odds_now, prior)
                    analysis = live_analysis.analyze_race(odds_now, frozen_agf, withdrawn | suspicious)
                    pool_snapshot = live_analysis.extract_pool_snapshot(race_raw)
                    sample_at = datetime.now(TZ)
                    prior_t5 = [r for r in signal_rows
                                if r.get("kind") == "MARKET_SAMPLE"
                                and r.get("hipodrom_key") == race_key[0]
                                and r.get("kosu_no") == race_key[1]
                                and isinstance(r.get("seconds_to_start"), (int, float))
                                and 180 <= r["seconds_to_start"] <= 330]
                    late_money = []
                    if 30 <= seconds <= 90 and prior_t5:
                        base_sample = min(prior_t5, key=lambda r: abs(r["seconds_to_start"] - 300))
                        base_pg = {int(r["at_no"]): r.get("p_g") for r in
                                   (base_sample.get("analysis") or {}).get("runners", [])}
                        gains = {
                            r["at_no"]: r["p_g"] - base_pg[r["at_no"]]
                            for r in analysis.get("runners", [])
                            if r.get("p_g") is not None and base_pg.get(r["at_no"]) is not None
                        }
                        biggest_gain = max(gains.values(), default=0.0)
                        if biggest_gain >= 0.02:
                            late_money = [n for n, gain in gains.items()
                                          if abs(gain - biggest_gain) <= 1e-12]
                    agf_ranked = sorted(
                        (r for r in analysis.get("runners", []) if r.get("p_a") is not None),
                        key=lambda r: r["p_a"], reverse=True
                    )
                    double_rule = (agf_ranked[1]["at_no"] if len(agf_ranked) > 1
                                   and agf_ranked[1]["at_no"] in late_money else None)
                    close_reference = [r for r in signal_rows
                                       if r.get("kind") == "MARKET_SAMPLE"
                                       and r.get("hipodrom_key") == race_key[0]
                                       and r.get("kosu_no") == race_key[1]
                                       and isinstance(r.get("seconds_to_start"), (int, float))
                                       and 0 < r["seconds_to_start"] <= 90]
                    close_movement = {}
                    if -120 <= seconds <= 0 and close_reference:
                        ref = min(close_reference, key=lambda r: r["seconds_to_start"])
                        ref_pg = {int(r["at_no"]): r.get("p_g") for r in
                                  (ref.get("analysis") or {}).get("runners", [])}
                        close_movement = {str(r["at_no"]): r["p_g"] - ref_pg[r["at_no"]]
                                          for r in analysis.get("runners", [])
                                          if r.get("p_g") is not None and ref_pg.get(r["at_no"]) is not None}
                    sample = {
                        "kind": "MARKET_SAMPLE", "source": "GHA_COLLECTOR",
                        "date": target.isoformat(), "hipodrom_key": race_key[0], "kosu_no": race_key[1],
                        "captured_at_tr": sample_at.isoformat(), "seconds_to_start": seconds,
                        "seconds_to_start_source": "OFFICIAL_PROGRAM", "timestampDiff_seconds": diff,
                        "payload_generated_at_tr": payload_generated.isoformat() if payload_generated else None,
                        "post_time": schedule.get("post_time"), "schedule": {
                            "post_time": schedule.get("post_time"),
                            "expected_buckets": len(BUCKET_OFFSETS),
                            "sixli_groups": schedule.get("sixli_groups", []),
                        },
                        "agf_status": analysis.get("agf_status", "AGF_YOK"),
                        "frozen_agf": frozen_agf or None, "analysis": analysis,
                        "late_money_t5_to_t1": late_money, "double_rule_agf2_late": double_rule,
                        "close_movement_t1_to_start": close_movement or None,
                        "exotic_analysis": live_analysis.value_tickets(analysis, None),
                        "odds": {str(k): v for k, v in odds_now.items()},
                        "suspicious_withdrawals": sorted(suspicious),
                        "pools": pool_snapshot, "raw_market": race_raw,
                        "market_http_status": status,
                    }
                    live_analysis.append_jsonl(signal_path, sample)
                    signal_rows.append(sample)
                    if 60 <= seconds <= 180:
                        for runner in analysis.get("runners", []):
                            if not runner.get("value_signal"):
                                continue
                            paper_key = f"{target.isoformat()}:{race_key[0]}:{race_key[1]}:{runner['at_no']}"
                            if paper_key in paper_signal_keys:
                                continue
                            paper_row = {
                                "kind": "PAPER_SIGNAL", "event_key": paper_key,
                                "date": target.isoformat(), "hipodrom_key": race_key[0],
                                "kosu_no": race_key[1], "at_no": runner["at_no"],
                                "signal_at_tr": sample_at.isoformat(), "bucket": "T-2",
                                "p_f": runner.get("p_f"), "p_a": runner.get("p_a"),
                                "p_g": runner.get("p_g"), "ganyan_t2": runner.get("ganyan"),
                                "ev": runner.get("fusion_value"), "threshold": 1.10,
                                "result_status": "PENDING", "net_return": None,
                            }
                            live_analysis.append_jsonl(signal_path, paper_row)
                            signal_rows.append(paper_row)
                            paper_signal_keys.add(paper_key)
                    previous_odds[race_key] = odds_now
                    topic = os.environ.get("NTFY_TOPIC", "").strip()
                    if topic and seconds > 0:
                        for event, threshold in (("T-25", 1500), ("T-5", 300), ("T-1", 60)):
                            cadence = 60 if threshold == 1500 else (10 if threshold == 300 else 5)
                            if threshold - cadence * 1.5 < seconds <= threshold:
                                event_key = f"{target.isoformat()}:{race_key[0]}:{race_key[1]}:{event}"
                                if event_key not in sent_notifications:
                                    evs = [r for r in analysis.get("runners", []) if r.get("value_signal")]
                                    names = ",".join(f"{r['at_no']}({r['fusion_value']:.2f})" for r in evs[:4]) or "yok"
                                    message = (f"{event} | {race_key[0]} K{race_key[1]} | "
                                               f"AGF={analysis.get('agf_status')} | "
                                               f"Füzyon EV eşiği sinyali: {names} | kağıt modu")
                                    try:
                                        live_analysis.ntfy_publish(topic, message)
                                        sent = {"kind": "NOTIFICATION_SENT", "event_key": event_key,
                                                "event": event, "race": f"{race_key[0]}-{race_key[1]}",
                                                "sent_at_tr": datetime.now(TZ).isoformat(),
                                                "message": message}
                                        live_analysis.append_jsonl(signal_path, sent)
                                        sent_notifications.add(event_key)
                                        print(f"NTFY TR={sent['sent_at_tr']} EVENT={event} "
                                              f"RACE={sent['race']} status=OK", flush=True)
                                    except Exception as exc:
                                        print(f"NTFY_FAIL TR={datetime.now(TZ).isoformat(timespec='seconds')} "
                                              f"EVENT={event} RACE={race_key[0]}-{race_key[1]} "
                                              f"ERROR={type(exc).__name__}", flush=True)
                    nearest = nearest_bucket(seconds)
                    choice = choose_bucket(seconds)
                    if choice is None:
                        if seconds <= 0:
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
                    payload_id = payload_generated.isoformat() if payload_generated else None
                    if payload_id and last_payload.get(race_key) == payload_id:
                        log_skip(race_key, bucket, "DUPLICATE_PAYLOAD",
                                 f"PAYLOAD_GENERATED={payload_id}", logged_skips)
                        continue

                    official = set(schedule.get("at_nos", set())) if schedule else set()
                    if race_raw is None:
                        record_status = "MARKET_TOKEN_MISSING" if status == "NO_TOKEN" else f"MARKET_HTTP_{status}"
                    elif market is None:
                        bahisler = market_meta.get("bahisler")
                        record_status = "EMPTY_MUHTEMEL" if not isinstance(bahisler, list) or not bahisler else "PARSE_FAIL"
                    elif not schedule or not official:
                        record_status = "PROGRAM_MISSING"
                    elif (set(market) | scratched) - official:
                        record_status = "PROGRAM_MISMATCH"
                    else:
                        record_status = "OK"
                    numbers = sorted(official or (set(market) if market else set()))
                    runners = []
                    for at_no in numbers:
                        value = market.get(at_no) if market else None
                        if value is None:
                            runner_status = "KOSMAZ" if at_no in scratched else (record_status if record_status != "OK" else "MARKET_MISSING")
                            runners.append({"at_no": at_no, "ganyan_muhtemel": None,
                                            "favori": None, "market_status": runner_status})
                        else:
                            runners.append({"at_no": at_no, "ganyan_muhtemel": value["ganyan"],
                                            "favori": value["favori"], "market_status": "PRICED"})
                    captured_at = datetime.now(TZ)
                    source_stamp = epoch_to_tr(market_meta.get("timestamp"))
                    row = {
                        "schema_version": 4, "source": "GHA_COLLECTOR", "date": target.isoformat(),
                        "hipodrom_key": race_key[0], "kosu_no": race_key[1], "bucket": bucket,
                        "bucket_target_seconds_to_start": BUCKET_OFFSETS[bucket],
                        "actual_seconds_to_start": seconds_to_start, "bucket_delta_seconds": bucket_delta,
                        "seconds_to_start_source": "OFFICIAL_PROGRAM",
                        "official_post_time_tr": race_datetime(target, schedule.get("post_time")).isoformat(),
                        "fetched_at_tr": fetched_at.isoformat(),
                        "timestampDiff_raw": raw_diff, "timestampDiff_seconds": diff,
                        "captured_at_tr": captured_at.isoformat(), "source_timestamp": market_meta.get("timestamp"),
                        "source_timestamp_tr": source_stamp.isoformat() if source_stamp else None,
                        "payload_generated_at_tr": payload_id,
                        "payload_age_seconds": round(payload_age, 1) if payload_age is not None else None,
                        "source_last_modified": headers.get("last-modified"),
                        "source_last_modified_tr": http_date_to_tr(headers.get("last-modified")),
                        "collector_version": VERSION,
                        "record_status": record_status, "market_http_status": status,
                        "unexpected_market_at_nos": sorted(set(market or {}) - official) if official else [],
                        "runners": runners,
                        "pair_pools": parse_pair_pools(market_meta),
                    }
                    with jsonl_path.open("a", encoding="utf-8", newline="\n") as output:
                        output.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
                    seen.add(record_key)
                    if payload_id:
                        last_payload[race_key] = payload_id
                    live_analysis.append_jsonl(signal_path, {
                        "kind": "BUCKET_CAPTURE", "date": target.isoformat(),
                        "hipodrom_key": race_key[0], "kosu_no": race_key[1],
                        "bucket": bucket, "captured_at_tr": captured_at.isoformat(),
                        "ganyan": {str(k): v for k, v in odds_now.items()},
                    })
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

                if last_times and datetime.now(TZ) >= max(last_times) + timedelta(minutes=RESULT_GRACE_MINUTES):
                    collect_official_results(program_base, target, schedules, result_path,
                                             seen_results, {})
                    end_reason = "LAST_RACE_STARTED"
                    break

            elapsed = time.monotonic() - started
            if elapsed >= MAX_RUNTIME_SECONDS:
                end_reason = MAX_RUNTIME_REASON
                break
            if time.monotonic() - last_push >= PUSH_INTERVAL_SECONDS:
                if not push_data(data_dir, jsonl_path, heartbeat_path, result_path, target, schedules):
                    raise CollectorError("GIT_PUSH_FAILED")
                last_push = time.monotonic()
            closest = min((row[0] for row in timestamps), default=None)
            cadence = live_analysis.sample_interval(closest)
            wait = max(0.0, cadence - (time.monotonic() - cycle_start))
            time.sleep(wait)
    except Exception as exc:
        end_reason = str(exc) if isinstance(exc, CollectorError) else f"UNEXPECTED:{type(exc).__name__}"
        heartbeat.update(status="ERROR", error=end_reason)
        write_heartbeat(heartbeat_path, heartbeat)
        print(f"STOP TR={datetime.now(TZ).isoformat(timespec='seconds')} reason={end_reason}", flush=True)
    finally:
        heartbeat.update(
            updated_at_tr=datetime.now(TZ).isoformat(),
            status="ERROR" if end_reason not in OK_REASONS | {"RUNNING"} else "FINISHED",
            written_buckets=written_total,
            end_reason=end_reason,
        )
        write_heartbeat(heartbeat_path, heartbeat)
        final_push_ok = push_data(data_dir, jsonl_path, heartbeat_path, result_path, target, schedules)
        if not final_push_ok and end_reason in OK_REASONS:
            end_reason = "GIT_PUSH_FAILED"
        print(
            f"END TR={datetime.now(TZ).isoformat(timespec='seconds')} "
            f"reason={end_reason} cycles={cycle_no} written={written_total}",
            flush=True,
        )
    # Chain on max runtime and on errors while the window is still open (bounded by
    # MAX_DAILY_CHAIN_LINKS), so a crash no longer ends the day's coverage.
    try:
        dispatch_chain_if_needed(target, schedules, end_reason)
    except CollectorError as exc:
        if end_reason in OK_REASONS:
            raise
        print(f"CHAIN TR={datetime.now(TZ).isoformat(timespec='seconds')} result=FAILED error={exc}", flush=True)
    if end_reason not in OK_REASONS:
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
