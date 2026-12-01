from __future__ import annotations

import json
import math
import re
import unicodedata
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ALPHA = 0.597588
BETA = 0.469629
EV_THRESHOLD = 1.10
TZ = ZoneInfo("Europe/Istanbul")


def normalize_text(value: object) -> str:
    text = unicodedata.normalize("NFKD", str(value or "").strip().upper())
    return "".join(ch for ch in text if not unicodedata.combining(ch))


def parse_agf_percent(value: object) -> float | None:
    if value is None:
        return None
    match = re.search(r"([0-9]+(?:[,.][0-9]+)?)", str(value).replace("%", ""))
    if not match:
        return None
    try:
        number = float(match.group(1).replace(",", "."))
    except ValueError:
        return None
    return number if 0 <= number <= 100 else None


def sample_interval(seconds_to_start: float | None) -> int:
    if seconds_to_start is None:
        return 60
    if seconds_to_start > 600:
        return 60
    if seconds_to_start > 180:
        return 10
    if seconds_to_start > 0:
        return 5
    if seconds_to_start >= -120:
        return 15
    return 60


def _softmax(logits: list[float]) -> list[float]:
    if not logits:
        return []
    peak = max(logits)
    values = [math.exp(x - peak) for x in logits]
    total = sum(values)
    return [x / total for x in values] if total > 0 else []


def analyze_race(odds_by_horse: dict[int, float], agf_by_horse: dict[int, float | None],
                 withdrawn: set[int] | None = None) -> dict:
    scratched = withdrawn or set()
    active = {int(n): float(g) for n, g in odds_by_horse.items()
              if int(n) not in scratched and math.isfinite(float(g)) and float(g) >= 1.0}
    inv = {n: 1.0 / g for n, g in active.items()}
    denom = sum(inv.values())
    p_g = {n: x / denom for n, x in inv.items()} if denom else {}
    agf = {n: float(agf_by_horse[n]) for n in active if n in agf_by_horse
           and agf_by_horse[n] is not None and float(agf_by_horse[n]) > 0}
    total = sum(agf.values())
    complete = bool(active) and len(agf) == len(active) and total > 0
    p_a = {n: x / total for n, x in agf.items()} if total else {}
    p_f = {}
    if complete:
        nums = list(active)
        p_f = dict(zip(nums, _softmax([
            ALPHA * math.log(p_a[n]) + BETA * math.log(p_g[n]) for n in nums
        ])))
    runners = []
    for n in sorted(active):
        g, pa, pg, pf = active[n], p_a.get(n), p_g.get(n), p_f.get(n)
        runners.append({"at_no": n, "ganyan": g, "agf_pct": agf.get(n),
                        "p_g": pg, "p_a": pa, "d": pa - pg if pa is not None else None,
                        "p_f": pf, "fusion_value": pf * g if pf is not None else None,
                        "value_signal": bool(pf is not None and pf * g >= EV_THRESHOLD)})
    return {"agf_status": "OK" if complete else "AGF_YOK",
            "fusion_status": "OK" if complete else "AGF_YOK",
            "overround": denom or None, "takeout": 1 - 1 / denom if denom else None,
            "runners": runners, "active_horses": sorted(active),
            "withdrawn_horses": sorted(scratched)}


def detect_suspicious_withdrawals(current_odds: dict[int, float],
                                  previous_odds: dict[int, float] | None) -> set[int]:
    if not previous_odds:
        return set()
    low = {n: g for n, g in current_odds.items() if g and g < 1.10}
    before = [float(previous_odds[n]) for n in current_odds
              if n in previous_odds and n not in low and float(previous_odds[n]) > 0]
    now = [float(g) for n, g in current_odds.items() if n not in low and g and float(g) > 0]
    return set(low) if before and now and sum(now)/len(now) >= 1.5 * sum(before)/len(before) else set()


def harville_probabilities(p_win: dict[int, float]) -> dict:
    total = sum(p_win.values())
    if not p_win or abs(total - 1) > 1e-6 or any(p <= 0 or p >= 1 for p in p_win.values()):
        return {"status": "NO_DATA", "unordered": {}, "ordered": {}}
    ordered = {f"{a}-{b}": pa * pb / (1 - pa) for a, pa in p_win.items()
               for b, pb in p_win.items() if a != b}
    unordered = {}
    nums = sorted(p_win)
    for i, a in enumerate(nums):
        for b in nums[i+1:]:
            unordered[f"{a}-{b}"] = ordered[f"{a}-{b}"] + ordered[f"{b}-{a}"]
    return {"status": "OK", "unordered": unordered, "ordered": ordered}


def value_tickets(race: dict, payouts: dict[str, float] | None = None) -> dict:
    if race.get("fusion_status") != "OK":
        return {"status": "AGF_YOK", "ikili": [], "sirali_ikili": [], "cifte": []}
    probs = harville_probabilities({r["at_no"]: r["p_f"] for r in race["runners"] if r.get("p_f")})
    if probs["status"] != "OK" or not payouts:
        return {"status": "NO_DATA", "ikili": [], "sirali_ikili": [], "cifte": []}
    out = {"status": "OK", "ikili": [], "sirali_ikili": [], "cifte": [], "cifte_status": "NO_DATA"}
    for kind, key in (("ikili", "unordered"), ("sirali_ikili", "ordered")):
        prefix = "IKILI" if kind == "ikili" else "SIRALI_IKILI"
        for combo, p in probs[key].items():
            payout = payouts.get(f"{prefix}:{combo}")
            if payout and p * payout >= EV_THRESHOLD:
                out[kind].append({"combo": combo, "probability": p, "payout": payout, "ev": p*payout})
    return out


def ntfy_publish(topic: str, message: str) -> None:
    from urllib.request import Request, urlopen
    topic = topic.strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", topic):
        raise ValueError("NTFY_TOPIC_INVALID")
    request = Request(f"https://ntfy.sh/{topic}", data=message.encode(),
                      headers={"Title": "BANKORAY", "Priority": "default"}, method="POST")
    with urlopen(request, timeout=15) as response:
        if response.status not in (200, 201):
            raise RuntimeError(f"NTFY_HTTP_{response.status}")


def append_jsonl(path: Path, row: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")


def read_jsonl(path: Path) -> list[dict]:
    rows = []
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                row = json.loads(line)
                if isinstance(row, dict):
                    rows.append(row)
            except json.JSONDecodeError:
                continue
    return rows


def render_paper_report(signal_path: Path, report_path: Path, target: date, schedules=None) -> Path:
    all_rows = []
    for path in sorted(signal_path.parent.glob("*.jsonl")):
        all_rows.extend(read_jsonl(path))
    rows = [r for r in all_rows if r.get("date") in (None, target.isoformat())]
    races = {}
    for row in rows:
        if row.get("kind") == "MARKET_SAMPLE":
            key = (row.get("hipodrom_key"), int(row.get("kosu_no")))
            races.setdefault(key, []).append(row)
    schedules = schedules or {}
    for key in schedules:
        races.setdefault(key, [])
    expected = len(schedules) * 4
    captured = {(r.get("hipodrom_key"), int(r.get("kosu_no")), r.get("bucket"))
                for r in rows if r.get("kind") == "BUCKET_CAPTURE"}
    daily_signals = [r for r in rows if r.get("kind") == "PAPER_SIGNAL"]
    all_signals = [r for r in all_rows if r.get("kind") == "PAPER_SIGNAL"]
    outcomes = [r for r in all_rows if r.get("kind") == "PAPER_RESULT"]
    realized_wins = sum(1 for r in outcomes if r.get("finish_order") == 1)
    expected_wins = sum(float(r["p_f"]) for r in all_signals if r.get("p_f") is not None)
    returns = [r.get("net_return") for r in outcomes]
    roi = None if not outcomes or any(x is None for x in returns) else sum(returns) / len(returns)
    by_race = {}
    for signal in daily_signals:
        by_race.setdefault((signal.get("hipodrom_key"), signal.get("kosu_no")), []).append(signal)
    lines = [f"# Kağıt Takip — {target:%d.%m.%Y}", "",
             f"Güncelleme: {datetime.now(TZ):%Y-%m-%d %H:%M:%S} TR", "",
             "- Gerçek bahis yapılmaz; sinyaller kanıtlanmış avantaj değildir.",
             "- Füzyon sabit: alpha=0.597588, beta=0.469629, p_f × G ≥ 1.10.",
             "- Sonuç ve final ganyan doğrulanana kadar net getiri NO_DATA.", "",
             "## Günün özeti", "",
             f"- Resmî koşu: {len(schedules)}",
             f"- Kapsama: {len(captured)} / {expected} bucket",
             f"- T-2 kağıt sinyali: {len(daily_signals)} at",
             f"- Sonuçlanan koşu: NO_DATA (ayrıştırılmış sonuç yok)", "",
             "## Birikimli kağıt performansı", "",
             f"- Sinyal: {len(all_signals)} at",
             f"- Gerçek kazanan: {realized_wins} / {len(outcomes)} sonuçlu sinyal",
             f"- Beklenen kazanan: {expected_wins:.4f}",
             f"- Net getiri / ROI: {'NO_DATA' if roi is None else f'{sum(returns):.4f} / {roi:.4%}'}", "",
             "| Koşu | AGF | Market örnek | Füzyon EV sinyali | T-5→T-1 geç para | AGF #2 + geç at | Sonuç |",
             "|---|---|---:|---|---|---|---|"]
    for key in sorted(races, key=lambda k: (str(k[0]), int(k[1]))):
        samples = races[key]
        latest = samples[-1] if samples else {}
        analysis = latest.get("analysis") or {}
        candidates = by_race.get(key, [])
        evs = ", ".join(f"{r['at_no']} (G={r.get('ganyan_t2')}, EV={r.get('ev'):.2f})"
                        for r in candidates if isinstance(r.get("ev"), (int, float))) or "—"
        late = ", ".join(map(str, latest.get("late_money_t5_to_t1") or [])) or "—"
        double = latest.get("double_rule_agf2_late")
        group = f"{key[0]} K{key[1]}"
        result = next((r for r in outcomes if r.get("date") == target.isoformat()
                       and r.get("hipodrom_key") == key[0]
                       and int(r.get("kosu_no", -1)) == int(key[1])), None)
        result_text = str(result.get("finish_order")) if result else "bekleniyor / NO_DATA"
        lines.append(f"| {group} | {analysis.get('agf_status','AGF_YOK')} | {len(samples)} | "
                     f"{evs} | {late} | {double if double is not None else '—'} | {result_text} |")
    lines += ["", "## Exotic havuzlar", "",
              "İkili/Sıralı İkili/Çifte ham havuz verisi saklanır; doğrulanmış ödeme eşlemesi yoksa EV: NO_DATA.", ""]
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text("\n".join(lines), encoding="utf-8")
    return report_path

def extract_pool_snapshot(raw_market: dict | None) -> dict:
    data = raw_market.get("data") if isinstance(raw_market, dict) else None
    meta = data.get("muhtemeller") if isinstance(data, dict) else None
    bahisler = meta.get("bahisler") if isinstance(meta, dict) else None
    if not isinstance(bahisler, list):
        return {"status": "NO_DATA", "raw_pools": []}
    pools = [{"code": item.get("B"), "is_ganyan": item.get("isGanyan"),
              "entries": item.get("muhtemeller") if isinstance(item.get("muhtemeller"), list) else []}
             for item in bahisler if isinstance(item, dict)]
    return {"status": "OK" if pools else "NO_DATA", "raw_pools": pools}


def sync_paper_results(result_path: Path, signal_path: Path, target: date) -> list[dict]:
    signal_rows = read_jsonl(signal_path)
    existing = {r.get("event_key") for r in signal_rows if r.get("kind") == "PAPER_RESULT"}
    signals = [r for r in signal_rows if r.get("kind") == "PAPER_SIGNAL"]
    added = []
    for result in read_jsonl(result_path):
        if result.get("result_status") != "PARSED":
            continue
        try:
            track, race, horse = str(result["hipodrom_key"]), int(result["kosu_no"]), int(result["at_no"])
            finish = int(result["finish_order"])
        except (KeyError, TypeError, ValueError):
            continue
        event_key = f"{target.isoformat()}:{track}:{race}:{horse}:RESULT"
        if event_key in existing:
            continue
        paper = next((r for r in signals if r.get("hipodrom_key") == track
                      and int(r.get("kosu_no", -1)) == race and int(r.get("at_no", -1)) == horse), None)
        if paper is None:
            continue
        final_g = result.get("ganyan_final", result.get("final_ganyan"))
        try:
            final_g = float(str(final_g).replace(",", ".")) if final_g is not None else None
        except (ValueError, TypeError):
            final_g = None
        net = None
        if paper and finish == 1 and final_g is not None:
            net = final_g - 1.0
        elif paper and finish != 1:
            net = -1.0
        row = {"kind": "PAPER_RESULT", "event_key": event_key, "date": target.isoformat(),
               "hipodrom_key": track, "kosu_no": race, "at_no": horse,
               "finish_order": finish, "ganyan_final": final_g,
               "net_return": net, "result_observed_at_tr": datetime.now(TZ).isoformat(),
               "status": "PARSED"}
        append_jsonl(signal_path, row)
        added.append(row)
        existing.add(event_key)
    return added
