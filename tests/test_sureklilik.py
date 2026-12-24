import json
import subprocess
import sys
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "collector"))
import heartbeat_watch
import run_loop
import selftest_probe

TZ = run_loop.TZ
DAY = date(2026, 12, 4)


def tr(hour, minute, second=0, day=DAY):
    return datetime(day.year, day.month, day.day, hour, minute, second, tzinfo=TZ)


class WindowTests(unittest.TestCase):
    def test_window_is_first_post_minus_60_to_last_post_plus_45(self):
        schedules = {("ANTALYA", 1): {"post_time": "15:00"}, ("IZMIR", 6): {"post_time": "20:30"},
                     ("IZMIR", 1): {"post_time": "17:45"}, ("X", 1): {}}
        self.assertEqual(run_loop.day_window(DAY, schedules), (tr(14, 0), tr(21, 15)))
        self.assertIsNone(run_loop.day_window(DAY, {}))

    def test_runtime_is_five_and_a_half_hours(self):
        self.assertEqual(run_loop.MAX_RUNTIME_SECONDS, 330 * 60)
        self.assertEqual(run_loop.MAX_RUNTIME_REASON, "MAX_RUNTIME_330M")

    def test_chain_plan_from_10_tr_cron(self):
        links = selftest_probe.chain_plan(tr(12, 30), tr(22, 30), tr(10, 0))
        self.assertEqual([(a.strftime("%H:%M"), b.strftime("%H:%M")) for a, b in links],
                         [("10:00", "15:30"), ("15:30", "21:00"), ("21:00", "22:30")])

    def test_chain_wanted(self):
        schedules = {("IZMIR", 1): {"post_time": "17:45"}, ("IZMIR", 6): {"post_time": "20:30"}}
        self.assertIsNone(run_loop.chain_wanted(DAY, schedules, "MAX_RUNTIME_330M", tr(19, 0)))
        # A crash inside the window must continue the day (4 Dec: one run only).
        self.assertIsNone(run_loop.chain_wanted(DAY, schedules, "UNEXPECTED:NameError", tr(19, 0)))
        self.assertIsNone(run_loop.chain_wanted(DAY, schedules, "GIT_PUSH_FAILED", tr(16, 50)))
        self.assertEqual(run_loop.chain_wanted(DAY, schedules, "MAX_RUNTIME_330M", tr(21, 15)), "WINDOW_ENDED")
        self.assertEqual(run_loop.chain_wanted(DAY, schedules, "WINDOW_END", tr(19, 0)), "DAY_DONE")
        self.assertEqual(run_loop.chain_wanted(DAY, schedules, "HTTP_403:checksum.json", tr(19, 0)),
                         "NON_RETRYABLE")
        self.assertEqual(run_loop.chain_wanted(DAY, {}, "MAX_RUNTIME_330M", tr(19, 0)), "NO_PROGRAM")


class ChainDispatchTests(unittest.TestCase):
    schedules = {("IZMIR", 6): {"post_time": "23:59"}}

    def run_dispatch(self, listed_runs):
        calls = []

        def fake_run(cmd, **kwargs):
            calls.append(cmd)
            if cmd[:3] == ["gh", "run", "list"]:
                return subprocess.CompletedProcess(cmd, 0, json.dumps(listed_runs), "")
            return subprocess.CompletedProcess(cmd, 0, "", "")

        env = {"GH_TOKEN": "x", "GITHUB_RUN_ID": "100"}
        with mock.patch.object(run_loop.subprocess, "run", side_effect=fake_run), \
                mock.patch.dict(run_loop.os.environ, env), \
                mock.patch.object(run_loop, "datetime", wraps=datetime) as fake_dt:
            fake_dt.now.return_value = tr(20, 0)
            run_loop.dispatch_chain_if_needed(DAY, self.schedules, "MAX_RUNTIME_330M")
        return calls

    def test_dispatches_next_link(self):
        calls = self.run_dispatch([{"displayTitle": "tjk-muhtemel-collector", "status": "in_progress",
                                    "databaseId": 100}])
        self.assertEqual(calls[-1][:3], ["gh", "workflow", "run"])
        self.assertIn("chain_date=2026-12-04", calls[-1])
        self.assertIn("chain_depth=1", calls[-1])

    def test_pending_run_is_not_cancelled_by_a_second_dispatch(self):
        calls = self.run_dispatch([{"displayTitle": "tjk-muhtemel-collector", "status": "in_progress",
                                    "databaseId": 100},
                                   {"displayTitle": "tjk-muhtemel-collector", "status": "pending",
                                    "databaseId": 101}])
        self.assertEqual(len(calls), 1)

    def test_daily_link_limit(self):
        runs = [{"displayTitle": f"tjk-muhtemel-collector [chain:2026-12-04:{n}]", "status": "completed",
                 "databaseId": n} for n in range(1, run_loop.MAX_DAILY_CHAIN_LINKS + 1)]
        self.assertEqual(len(self.run_dispatch(runs)), 1)


class TimeAndStalePayloadTests(unittest.TestCase):
    """Real 2026-12-04 GHA rows (bankoray-data 2026/12/04.jsonl, run 47384662421)."""

    def test_epoch_utc_to_tr(self):
        self.assertEqual(run_loop.epoch_to_tr(1796403600), tr(20, 0))
        self.assertEqual(run_loop.epoch_to_tr(1796403600000), tr(20, 0))
        self.assertEqual(run_loop.epoch_to_tr(1796405400).isoformat(), "2026-12-04T20:30:00+03:00")
        self.assertIsNone(run_loop.epoch_to_tr("abc"))
        self.assertIsNone(run_loop.epoch_to_tr(True))

    def test_last_modified_gmt_to_tr(self):
        self.assertEqual(run_loop.http_date_to_tr("Fri, 04 Dec 2026 17:14:06 GMT"),
                         "2026-12-04T20:14:06+03:00")

    def test_izmir_k5_frozen_payload_is_stale(self):
        # Written as T-14 at 20:14:33 although IZMIR-5 was scheduled 20:00.
        state, age, generated = run_loop.payload_freshness(1796403600, 846.0, tr(20, 14, 33))
        self.assertEqual(state, "STALE_PAYLOAD")
        self.assertEqual(generated, tr(19, 45, 54))
        self.assertGreater(age, 1700)
        official = run_loop.official_seconds_to_start(DAY, {"post_time": "20:00"}, tr(20, 14, 33))
        self.assertLess(official, -120)

    def test_finished_antalya_race_is_stale(self):
        # ANTALYA-1 (15:00) was written as T-20 at 20:14:06.
        state, _, _ = run_loop.payload_freshness(1796385600, 1195.0, tr(20, 14, 6))
        self.assertEqual(state, "STALE_PAYLOAD")

    def test_live_izmir_k6_payload_is_fresh_and_bucketed_by_program(self):
        state, age, _ = run_loop.payload_freshness(1796405400, 944.0, tr(20, 14, 34))
        self.assertEqual(state, "FRESH")
        self.assertAlmostEqual(age, 18.0)
        seconds = run_loop.official_seconds_to_start(DAY, {"post_time": "20:30"}, tr(20, 20, 5))
        self.assertEqual(run_loop.choose_bucket(seconds)[0], "T-10")

    def test_missing_payload_time_is_not_bucketed(self):
        self.assertEqual(run_loop.payload_freshness(None, 300.0, tr(20, 0))[0], "PAYLOAD_TIME_UNKNOWN")
        self.assertIsNone(run_loop.official_seconds_to_start(DAY, {}, tr(20, 0)))

    def test_existing_payload_ids(self):
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "04.jsonl"
            path.write_text("\n".join([
                json.dumps({"hipodrom_key": "IZMIR", "kosu_no": 6, "payload_generated_at_tr": "a"}),
                json.dumps({"hipodrom_key": "IZMIR", "kosu_no": 6, "payload_generated_at_tr": "b"}),
                json.dumps({"hipodrom_key": "IZMIR", "kosu_no": 5}),
            ]) + "\n", encoding="utf-8")
            self.assertEqual(run_loop.existing_payload_ids(path), {("IZMIR", 6): "b"})


class WorkflowTests(unittest.TestCase):
    def test_collect_schedule_and_concurrency(self):
        text = (ROOT / ".github" / "workflows" / "collect.yml").read_text(encoding="utf-8")
        # A start every two hours: GitHub delivers a scheduled run 6-11 hours late.
        self.assertIn('cron: "23 21,23,1,3,5,7,9,11 * * *"', text)
        self.assertLess(text.index("collector/backfill.py"), text.index("collector/run_loop.py"))
        self.assertNotIn('cron: "30 14 * * *"', text)
        self.assertIn("group: bankoray-market-collector\n", text)
        self.assertIn("cancel-in-progress: false", text)

    def test_heartbeat_watch_every_15_minutes(self):
        text = (ROOT / ".github" / "workflows" / "heartbeat-watch.yml").read_text(encoding="utf-8")
        self.assertIn('cron: "*/15 7-21 * * *"', text)
        self.assertIn("secrets.NTFY_TOPIC", text)


class HeartbeatWatchTests(unittest.TestCase):
    window = (tr(14, 0), tr(21, 0))

    def hb(self, updated, **extra):
        value = {"date": "2026-12-04", "updated_at_tr": updated.isoformat(), "status": "RUNNING",
                 "window_start_tr": self.window[0].isoformat(), "window_end_tr": self.window[1].isoformat()}
        value.update(extra)
        return value

    def test_fresh(self):
        self.assertEqual(heartbeat_watch.evaluate(self.hb(tr(18, 0)), tr(18, 14), None)[0], "OK_FRESH")

    def test_stale_over_15_minutes(self):
        self.assertEqual(heartbeat_watch.evaluate(self.hb(tr(18, 0)), tr(18, 16), None)[0], "ALERT_STALE")

    def test_error_end_without_next_link_alerts(self):
        hb = self.hb(tr(16, 0), status="ERROR", end_reason="UNEXPECTED:NameError")
        self.assertEqual(heartbeat_watch.evaluate(hb, tr(16, 20), None)[0], "ALERT_STALE")

    def test_after_window_and_day_done(self):
        self.assertEqual(heartbeat_watch.evaluate(self.hb(tr(20, 0)), tr(21, 5), None)[0], "OK_WINDOW_ENDED")
        hb = self.hb(tr(20, 0), end_reason="WINDOW_END")
        self.assertEqual(heartbeat_watch.evaluate(hb, tr(20, 40), None)[0], "OK_DAY_DONE")

    def test_missing_heartbeat(self):
        self.assertEqual(heartbeat_watch.evaluate(None, tr(10, 10), self.window)[0], "OK_BEFORE_DAILY_START")
        self.assertEqual(heartbeat_watch.evaluate(None, tr(10, 45), self.window)[0], "ALERT_MISSING")
        self.assertEqual(heartbeat_watch.evaluate(None, tr(12, 0), None)[0], "OK_NO_PROGRAM")


if __name__ == "__main__":
    unittest.main()
