import json
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "collector"))
import backfill
import heartbeat_watch
import raw_fetch
import run_loop

FIX = ROOT / "tests" / "fixtures"
DAY = date(2026, 12, 14)
NOW = datetime(2026, 12, 15, 9, 0, tzinfo=run_loop.TZ)


def source(results=True):
    """Stands in for the network: hands out the real files of 14 December, Şanlıurfa."""
    def fetch(base, root, day):
        log = []
        for kind, name in (("program", "program"), ("sonuc", "result")):
            path = raw_fetch.raw_path(root, day, "SANLIURFA", kind)
            if day != DAY or path.is_file() or (kind == "sonuc" and not results):
                continue
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes((FIX / f"{name}_20261214_SANLIURFA.csv").read_bytes())
            log.append({"day": day.isoformat(), "track": "SANLIURFA", "kind": kind, "source_url": "https://x/" + name})
        return log
    return fetch


class BackfillTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.root = Path(self.dir.name)
        self.addCleanup(self.dir.cleanup)

    def go(self, now=NOW, **kw):
        return backfill.run("", self.root, DAY, DAY, now, fetch=source(**kw))

    def rows(self):
        path = backfill.result_path(self.root, DAY)
        return [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines()] if path.is_file() else []

    def test_dead_heat_has_two_winners_and_no_second(self):
        self.go()
        race = [r for r in self.rows() if r["kosu_no"] == 2 and r.get("finish_order")]
        self.assertEqual([r["finish_order"] for r in race][:3], [1, 1, 3])
        self.assertTrue(all(r["result_status"] == "PARSED" for r in race))
        self.assertEqual([bool(r.get("dead_heat")) for r in race][:3], [True, True, False])

    def test_a_head_margin_is_not_a_dead_heat(self):
        self.go()
        race = [r["finish_order"] for r in self.rows() if r["kosu_no"] == 3 and r.get("finish_order")]
        self.assertEqual(race, list(range(1, len(race) + 1)))

    def test_every_declared_horse_is_accounted_for_and_marked_late(self):
        report, added = self.go()
        x = report["days"][DAY.isoformat()]
        self.assertGreater(added, 0)
        self.assertEqual((x["missing_results"], x["unaccounted"]), ([], []))
        self.assertEqual(x["runners"], x["finishers"] + x["non_runners"])
        self.assertTrue(all(r["backfilled"] and r["observed_at_tr"] == NOW.isoformat() for r in self.rows()))

    def test_second_run_adds_nothing_and_repeats_no_alarm(self):
        self.go()
        before = self.rows()
        report, added = self.go()
        self.assertEqual((added, report["new"], self.rows()), (0, [], before))

    def test_late_results_raise_an_alarm_then_close(self):
        first, added = self.go(results=False)
        self.assertEqual(added, 0)
        self.assertTrue(any("sonucu yok" in x for x in first["new"]))
        second, added = self.go()
        self.assertGreater(added, 0)
        self.assertEqual(second["days"][DAY.isoformat()]["missing_results"], [])

    def test_an_older_reading_gets_a_corrected_one_beside_it(self):
        self.go()
        path = backfill.result_path(self.root, DAY)
        old = [{k: v for k, v in r.items() if k not in ("untimed", "margin_to_next", "dead_heat", "backfilled")}
               for r in self.rows() if r["result_status"] != "NON_RUNNER"]
        for r in old:
            if r["kosu_no"] == 2 and r.get("at_no") == 2:
                r["finish_order"] = 2
        path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in old), encoding="utf-8")
        (self.root / backfill.STATUS).unlink()
        report, added = self.go()
        self.assertGreater(added, 0)
        self.assertEqual(self.rows()[:len(old)], old)
        self.assertEqual(report["days"][DAY.isoformat()]["dead_heats"], 1)
        self.assertEqual(report["days"][DAY.isoformat()]["old_reading"], [])

    def test_a_night_run_does_not_count_as_the_day_done(self):
        beat = {"date": "2026-12-12", "end_reason": "BEFORE_DAILY_START", "updated_at_tr": "2026-12-12T04:53:26+03:00",
                "window_start_tr": "2026-12-12T13:00:00+03:00", "window_end_tr": "2026-12-12T22:15:00+03:00"}
        at = lambda hour: datetime(2026, 12, 12, hour, 30, tzinfo=run_loop.TZ)
        self.assertEqual(heartbeat_watch.evaluate(beat, at(9), None)[0], "OK_DAY_DONE")
        self.assertEqual(heartbeat_watch.evaluate(beat, at(13), None)[0], "ALERT_NOT_STARTED")
        self.assertEqual(heartbeat_watch.evaluate(beat, at(23), None)[0], "OK_WINDOW_ENDED")

    def test_an_empty_result_file_is_read_again(self):
        raw = raw_fetch.raw_path(self.root, DAY, "SANLIURFA", "sonuc")
        self.go(results=False)
        raw.write_bytes(b"")
        report, added = self.go()
        self.assertGreater(added, 0)
        self.assertEqual(report["days"][DAY.isoformat()]["missing_results"], [])

    def test_a_horse_written_twice_is_reported(self):
        self.go()
        path = backfill.result_path(self.root, DAY)
        path.write_text(path.read_text(encoding="utf-8") + next(json.dumps(r) for r in self.rows() if r.get("finish_order")) + "\n",
                        encoding="utf-8")
        self.assertEqual(len(backfill.audit(self.root, DAY)["duplicates"]), 1)

    def test_an_idle_check_writes_nothing(self):
        self.go()
        file = self.root / backfill.STATUS
        before = file.read_bytes()
        self.go(now=NOW.replace(hour=15))
        self.assertEqual(file.read_bytes(), before)

    def test_missing_market_prices_are_reported_never_written(self):
        report, _ = self.go()
        x = report["days"][DAY.isoformat()]
        self.assertEqual(len(x["races_without_market"]), x["races"])
        self.assertFalse(run_loop.date_paths(self.root, DAY)[0].exists())
        self.assertTrue(any("geri alınamaz" in a for a in report["new"]))


class TwoWriterTests(unittest.TestCase):
    """25 December 2026: another writer pushed first and the collector's rebase had no author."""

    def test_push_survives_another_writer_without_any_git_identity(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            env = {"HOME": folder, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": str(root / "none"),
                   "EMAIL": "", "PATH": os.environ["PATH"]}
            who = ["-c", "user.name=x", "-c", "user.email=x@x"]
            git = lambda where, *a: subprocess.run(["git", "-C", str(where), *a], check=True, capture_output=True)
            with mock.patch.dict(os.environ, env, clear=True):
                (root / "origin").mkdir()
                git(root / "origin", "init", "--bare", "-b", "main")
                git(root, "clone", str(root / "origin"), "other")
                (root / "other" / "a").write_text("1")
                git(root / "other", "add", "a")
                git(root / "other", *who, "commit", "-m", "first")
                git(root / "other", "push", "origin", "HEAD:main")
                git(root, "clone", str(root / "origin"), "mine")
                git(root / "mine", "config", "user.useConfigOnly", "true")
                (root / "other" / "b").write_text("2")
                git(root / "other", "add", "b")
                git(root / "other", *who, "commit", "-m", "second writer")
                git(root / "other", "push", "origin", "HEAD:main")
                mine = root / "mine"
                jsonl, beat = run_loop.date_paths(mine, DAY)
                jsonl.parent.mkdir(parents=True)
                jsonl.write_text("{}\n", encoding="utf-8")
                with mock.patch.object(run_loop, "regenerate_report", return_value=mine / "none"), \
                        mock.patch.object(run_loop.live_analysis, "render_paper_report"):
                    self.assertTrue(run_loop.push_data(mine, jsonl, beat, mine / "none2", DAY, {}))
                files = subprocess.run(["git", "-C", str(root / "origin"), "ls-tree", "-r", "--name-only", "main"],
                                       capture_output=True, text=True).stdout
                self.assertIn("2026/12/14.jsonl", files)
                self.assertIn("b", files.split())


if __name__ == "__main__":
    unittest.main()
