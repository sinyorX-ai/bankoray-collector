"""End-to-end smoke test of collect_loop with a fake medya-cdn (no network, no git)."""
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "collector"))
import run_loop

TZ = run_loop.TZ
PROGRAM = (ROOT / "tests" / "fixtures" / "program_20261204_IZMIR.csv").read_bytes()
_, IZMIR = run_loop.parse_program_csv(PROGRAM, "2026-12-04")


class StopLoop(Exception):
    pass


def fake_clock(when):
    class FakeDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return when if tz is None else when.astimezone(tz)
    return FakeDateTime


def payload(timestamp, diff, numbers):
    prices = [{"S1": str(n), "G": f"{2 + n},50"} for n in numbers]
    return json.dumps({"data": {"muhtemeller": {
        "timestamp": timestamp, "timestampDiff": diff,
        "bahisler": [{"B": "GANYAN", "isGanyan": True, "muhtemeller": prices}]}}}).encode()


def fake_get_bytes(checksum_status):
    numbers6 = sorted(IZMIR[("IZMIR", 6)]["at_nos"])
    numbers7 = sorted(IZMIR[("IZMIR", 7)]["at_nos"])

    def get_bytes(url):
        if url.endswith("/robots.txt"):
            return 404, b"", {}
        if "GunlukYarisProgrami" in url:
            return (200, PROGRAM, {}) if "zmir" in url else (404, b"", {})
        if "GunlukYarisSonuclari" in url:
            return 404, b"", {}
        if url.endswith("/checksum.json"):
            if checksum_status == 404:
                return 404, b"{}", {}
            runs = {"IZMIR-5": ["tok5"], "IZMIR-6": ["tok6"], "IZMIR-7": ["tok7"]}
            return 200, json.dumps({"date": "2026-12-04", "runs": runs}).encode(), {}
        if "/IZMIR-5-" in url:   # frozen after the 20:00 start (4 Dec log: timestampDiff=846)
            return 200, payload(1796403600, 846, numbers6), {"last-modified": "Fri, 04 Dec 2026 17:14:06 GMT"}
        if "/IZMIR-6-" in url:   # live: generated 20:20:16 TR for the 20:30 race
            return 200, payload(1796405400, 584, numbers6), {"last-modified": "Fri, 04 Dec 2026 17:20:20 GMT"}
        if "/IZMIR-7-" in url:   # stale: generated 20:10:00 TR
            return 200, payload(1796407200, 3000, numbers7), {}
        raise AssertionError(url)
    return get_bytes


class CollectLoopSmokeTests(unittest.TestCase):
    def run_loop_at(self, when, checksum_status=200):
        data = Path(self.tmp.name)
        env = {k: v for k, v in os.environ.items() if k != "NTFY_TOPIC"}
        env.update(MARKET_CHECKSUM_BASE_URL="https://vhs-medya-cdn.tjk.org/x",
                   MARKET_CDN_BASE_URL="https://vhs-medya-cdn.tjk.org/x",
                   PROGRAM_CSV_BASE_URL="https://medya-cdn.tjk.org/raporftp/TJKPDF",
                   GITHUB_RUN_ID="1", CHAIN_DEPTH="2")
        dispatched = []
        sleeps = []

        def fake_sleep(seconds):
            sleeps.append(seconds)
            raise StopLoop()

        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.object(run_loop, "datetime", fake_clock(when)), \
                mock.patch.object(run_loop, "get_bytes", fake_get_bytes(checksum_status)), \
                mock.patch.object(run_loop, "throttle", lambda: None), \
                mock.patch.object(run_loop, "push_data", lambda *a, **k: True), \
                mock.patch.object(run_loop, "dispatch_chain_if_needed",
                                  lambda t, s, reason: dispatched.append(reason)), \
                mock.patch.object(run_loop.time, "sleep", fake_sleep):
            run_loop.ROBOTS_CACHE.clear()
            try:
                result = run_loop.collect_loop(data)
            except run_loop.CollectorError as exc:
                result = str(exc)
        jsonl = data / "2026" / "12" / "04.jsonl"
        rows = [json.loads(line) for line in jsonl.read_text(encoding="utf-8").splitlines() if line]
        heartbeat = json.loads((data / "heartbeat" / "2026-12-04.json").read_text(encoding="utf-8"))
        return result, rows, heartbeat, dispatched

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def test_market_cycle_writes_only_fresh_program_timed_bucket(self):
        when = datetime(2026, 12, 4, 20, 20, 5, tzinfo=TZ)
        result, rows, heartbeat, dispatched = self.run_loop_at(when)
        self.assertEqual(result, "UNEXPECTED:StopLoop")     # the fake sleep ends the loop
        self.assertEqual(dispatched, ["UNEXPECTED:StopLoop"])
        self.assertEqual(len(rows), 1, rows)
        row = rows[0]
        self.assertEqual((row["hipodrom_key"], row["kosu_no"], row["bucket"]), ("IZMIR", 6, "T-10"))
        self.assertEqual(row["schema_version"], 4)
        self.assertEqual(row["actual_seconds_to_start"], 595)
        self.assertEqual(row["seconds_to_start_source"], "OFFICIAL_PROGRAM")
        self.assertEqual(row["official_post_time_tr"], "2026-12-04T20:30:00+03:00")
        self.assertEqual(row["source_timestamp_tr"], "2026-12-04T20:30:00+03:00")
        self.assertEqual(row["payload_generated_at_tr"], "2026-12-04T20:20:16+03:00")
        self.assertEqual(row["source_last_modified_tr"], "2026-12-04T20:20:20+03:00")
        self.assertEqual(row["record_status"], "OK")
        self.assertEqual(heartbeat["window_start_tr"], "2026-12-04T16:45:00+03:00")
        self.assertEqual(heartbeat["chain_depth"], "2")
        self.assertEqual(heartbeat["status"], "ERROR")

    def test_waits_for_window_before_first_race(self):
        when = datetime(2026, 12, 4, 10, 5, tzinfo=TZ)
        result, rows, heartbeat, _ = self.run_loop_at(when, checksum_status=404)
        self.assertEqual(rows, [])
        self.assertEqual(heartbeat["window_start_tr"], "2026-12-04T16:45:00+03:00")
        self.assertEqual(heartbeat["next_race"], "IZMIR-1")

    def test_late_night_cron_exits_without_chain_work(self):
        when = datetime(2026, 12, 4, 1, 5, tzinfo=TZ)
        result, rows, heartbeat, dispatched = self.run_loop_at(when)
        self.assertEqual(result, 0)
        self.assertEqual(heartbeat["end_reason"], "BEFORE_DAILY_START")
        self.assertEqual(dispatched, ["BEFORE_DAILY_START"])

    def test_after_window_end(self):
        when = datetime(2026, 12, 4, 23, 50, tzinfo=TZ)
        result, rows, heartbeat, dispatched = self.run_loop_at(when)
        self.assertEqual(result, 0)
        self.assertEqual(heartbeat["end_reason"], "WINDOW_END")


if __name__ == "__main__":
    unittest.main()
