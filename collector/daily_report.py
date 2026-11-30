from __future__ import annotations
import hashlib, json
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo
TZ = ZoneInfo("Europe/Istanbul")
BUCKETS = ("T-30", "T-10", "T-5", "T-2")
def _read_jsonl(path):
    rows = []
    if not path.is_file(): return rows
    with path.open("r", encoding="utf-8") as stream:
        for line in stream:
            try:
                item = json.loads(line)
                if isinstance(item, dict): rows.append(item)
            except (json.JSONDecodeError, TypeError): continue
    return rows
def _tr_time(raw):
    if not raw: return "—"
    try:
        value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if value.tzinfo is None: value = value.replace(tzinfo=TZ)
        return value.astimezone(TZ).strftime("%H:%M")
    except (ValueError, TypeError): return str(raw)
def _number(value):
    try:
        result = float(str(value).replace(",", "."))
        return result if result > 0 else None
    except (TypeError, ValueError): return None
def regenerate_report(data_dir: Path, target: date, schedules: dict, result_path=None) -> Path:
    jsonl_path = data_dir / f"{target:%Y}" / f"{target:%m}" / f"{target:%d}.jsonl"
    captures = _read_jsonl(jsonl_path)
    results = _read_jsonl(result_path) if result_path else []
    races = dict(schedules)
    by_race = {}
    for row in captures:
        try: key = (str(row["hipodrom_key"]), int(row["kosu_no"]))
        except (KeyError, TypeError, ValueError): continue
        by_race.setdefault(key, []).append(row); races.setdefault(key, {})
    result_by_race = {}
    for row in results:
        try: key = (str(row["hipodrom_key"]), int(row["kosu_no"]))
        except (KeyError, TypeError, ValueError): continue
        result_by_race.setdefault(key, []).append(row); races.setdefault(key, {})
    official = set(schedules); expected = len(official) * len(BUCKETS)
    seen = {(row.get("hipodrom_key"), row.get("kosu_no"), row.get("bucket")) for row in captures}
    captured = sum(1 for track, race, bucket in seen if (track, race) in official and bucket in BUCKETS)
    result_races = {key for key, rows in result_by_race.items() if any(r.get("result_status") == "PARSED" for r in rows)}
    lines = [f"# Günlük Yarış Raporu — {target:%d.%m.%Y}", "",
             f"Güncelleme: {datetime.now(TZ).strftime('%Y-%m-%d %H:%M:%S')} TR", "",
             "## Günün özeti", "", f"- Resmî koşu sayısı: {len(official)}",
             f"- Kapsama: {captured} / {expected} bucket",
             f"- Sonuçlanan koşu: {len(result_races)}", ""]
    if not official: lines += ["Resmî program henüz yüklenemedi; kapsama paydası 0/0 olarak bırakıldı.", ""]
    for key in sorted(races, key=lambda x: (x[0], x[1])):
        track, race_no = key; schedule = races[key]; post = schedule.get("post_time")
        post_display = _tr_time(f"{target.isoformat()}T{post}:00" if post else None)
        lines += [f"## {track} — {race_no}. koşu — {post_display} TR", "",
                  "| At | T-30 | T-10 | T-5 | T-2 | Değişim % | Sonuç |",
                  "|---:|---:|---:|---:|---:|---:|---:|"]
        horse_ids = set(schedule.get("at_nos", set())); values = {}
        for row in by_race.get(key, []):
            bucket = row.get("bucket")
            for runner in row.get("runners") or []:
                try: at_no = int(runner.get("at_no"))
                except (TypeError, ValueError, AttributeError): continue
                horse_ids.add(at_no)
                if bucket in BUCKETS:
                    values.setdefault(at_no, {})[bucket] = {"odds": _number(runner.get("ganyan_muhtemel")),
                                                            "captured": str(row.get("captured_at_tr") or "")}
        finish = {}
        for row in result_by_race.get(key, []):
            if row.get("result_status") == "PARSED":
                try: finish[int(row["at_no"])] = int(row["finish_order"])
                except (KeyError, TypeError, ValueError): continue
        for at_no in sorted(horse_ids):
            bucket_values = values.get(at_no, {})
            cells = [f"{bucket_values[b]['odds']:g}" if b in bucket_values and bucket_values[b]["odds"] is not None else "—" for b in BUCKETS]
            ordered = sorted((v["captured"], v["odds"]) for v in bucket_values.values() if v["odds"] is not None and v["captured"])
            change = "—"
            if len(ordered) >= 2 and ordered[0][1]:
                pct = (ordered[-1][1] - ordered[0][1]) / ordered[0][1] * 100
                change = f"{'⬇ ' if pct <= -20 else ''}{pct:+.1f}%"
            lines.append(f"| {at_no} | " + " | ".join(cells) + f" | {change} | {finish.get(at_no, 'bekleniyor')} |")
        if not horse_ids: lines.append("| — | — | — | — | — | — | bekleniyor |")
        lines.append("")
    raw_samples = [row for row in results if row.get("result_status") == "FORMAT_UNVERIFIED"]
    if raw_samples:
        lines += ["## Sonuç biçimi — doğrulanmadı", "",
                  "İlk ham örnek aşağıdadır. Alan yapısı doğrulanmadığı için at numarası veya bitiriş sırası üretilmedi.",
                  "", "Ham payload:", "", json.dumps(raw_samples[0].get("raw_payload"), ensure_ascii=False, indent=2), ""]
    out = data_dir / "rapor" / f"{target.isoformat()}.md"
    out.parent.mkdir(parents=True, exist_ok=True); out.write_text("\n".join(lines).rstrip() + "\n", encoding="utf-8")
    return out
def append_result_observation(path: Path, target: date, raw_payload, source_url=None) -> bool:
    encoded = json.dumps(raw_payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_file():
        for row in _read_jsonl(path):
            if row.get("payload_sha256") == digest: return False
    row = {"date": target.isoformat(), "source": "GHA_COLLECTOR", "hipodrom_key": None,
           "kosu_no": None, "at_no": None, "finish_order": None, "result_status": "FORMAT_UNVERIFIED",
           "source_url": source_url, "observed_at_tr": datetime.now(TZ).isoformat(),
           "payload_sha256": digest, "raw_payload": raw_payload}
    with path.open("a", encoding="utf-8", newline="\n") as output:
        output.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
    return True
def explicit_result_urls(value):
    found = []
    if isinstance(value, str) and value.strip().startswith("https://"): found.append(value.strip())
    elif isinstance(value, dict):
        for child in value.values(): found.extend(explicit_result_urls(child))
    elif isinstance(value, list):
        for child in value: found.extend(explicit_result_urls(child))
    return list(dict.fromkeys(found))
