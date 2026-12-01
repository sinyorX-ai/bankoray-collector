import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "collector"))
import live_analysis
import run_loop


class LiveAnalysisTests(unittest.TestCase):
    def test_fixed_fusion_math(self):
        out = live_analysis.analyze_race({1: 2.0, 2: 4.0, 3: 8.0},
                                         {1: 50.0, 2: 30.0, 3: 20.0})
        self.assertEqual(out["agf_status"], "OK")
        self.assertAlmostEqual(sum(r["p_g"] for r in out["runners"]), 1.0)
        self.assertAlmostEqual(sum(r["p_f"] for r in out["runners"]), 1.0)
        self.assertEqual((live_analysis.ALPHA, live_analysis.BETA,
                          live_analysis.EV_THRESHOLD), (0.597588, 0.469629, 1.10))

    def test_missing_agf_disables_fusion(self):
        out = live_analysis.analyze_race({1: 2.0, 2: 3.0}, {1: 60.0})
        self.assertEqual(out["agf_status"], "AGF_YOK")
        self.assertTrue(all(r["p_f"] is None for r in out["runners"]))

    def test_polling_windows(self):
        self.assertEqual(live_analysis.sample_interval(1801), 60)
        self.assertEqual(live_analysis.sample_interval(600), 10)
        self.assertEqual(live_analysis.sample_interval(180), 5)
        self.assertEqual(live_analysis.sample_interval(-30), 15)
        self.assertEqual(live_analysis.sample_interval(-121), 60)

    def test_harville_probabilities(self):
        p = {1: .5, 2: .3, 3: .2}
        result = live_analysis.harville_probabilities(p)
        self.assertEqual(result["status"], "OK")
        self.assertAlmostEqual(sum(result["ordered"].values()), 1.0)
        self.assertAlmostEqual(sum(result["unordered"].values()), 1.0)

    def test_suspicious_withdrawal_heuristic(self):
        self.assertEqual(live_analysis.detect_suspicious_withdrawals(
            {1: 1.05, 2: 6.0, 3: 9.0}, {1: 1.2, 2: 3.0, 3: 4.0}), {1})

    def test_program_csv_agf_and_sixli_markers(self):
        csv_text = """Adana;(gün);01/12/2026
1. Kosu :   14.00;Maiden;3 Yaşlı Araplar
At No;At İsmi;Yaş;Baba;Anne;Kilo;Jokey;Sahip;Antrenör;St;AGF
1;AT BİR;3;X;Y;55;J;S;A;1;%60,00
2;AT İKİ;3;X;Y;55;J;S;A;2;%40,00
1. 6'LI GANYAN Bu koşudan başlar
2. Kosu :   14.30;Maiden;3 Yaşlı Araplar
At No;At İsmi;Yaş;Baba;Anne;Kilo;Jokey;Sahip;Antrenör;St;AGF
1;AT ÜÇ;3;X;Y;55;J;S;A;1;%50,00
2;AT DÖRT;3;X;Y;55;J;S;A;2;%50,00
"""
        track, schedules = run_loop.parse_program_csv(csv_text.encode("utf-8"), "2026-12-01")
        self.assertEqual(track, "ADANA")
        self.assertEqual(schedules[("ADANA", 1)]["runners"][1]["agf_pct"], 60.0)
        self.assertIn("1.6LI", schedules[("ADANA", 2)]["sixli_groups"])
        self.assertTrue(schedules[("ADANA", 1)]["sixli_first_leg"])

    def test_paper_report_writes_no_data_honestly(self):
        with tempfile.TemporaryDirectory() as d:
            signal = Path(d) / "signals.jsonl"
            report = Path(d) / "KAGIT_TAKIP.md"
            live_analysis.append_jsonl(signal, {
                "kind": "MARKET_SAMPLE", "hipodrom_key": "ADANA", "kosu_no": 1,
                "schedule": {"expected_buckets": 4}, "analysis": {"agf_status": "AGF_YOK", "runners": []}
            })
            live_analysis.render_paper_report(signal, report, date(2026, 12, 1))
            rendered = report.read_text(encoding="utf-8")
            self.assertIn("NO_DATA", rendered)
            self.assertIn("\n", rendered)
            self.assertNotIn("\\n", rendered)

    def test_result_maps_only_paper_signals(self):
        with tempfile.TemporaryDirectory() as d:
            signal = Path(d) / "signals.jsonl"
            results = Path(d) / "results.jsonl"
            live_analysis.append_jsonl(signal, {
                "kind": "PAPER_SIGNAL", "event_key": "sig",
                "date": "2026-12-01", "hipodrom_key": "ADANA",
                "kosu_no": 5, "at_no": 3, "p_f": .2
            })
            live_analysis.append_jsonl(results, {
                "result_status": "PARSED", "hipodrom_key": "ADANA",
                "kosu_no": 5, "at_no": 3, "finish_order": 1,
                "ganyan_final": 7.5
            })
            added = live_analysis.sync_paper_results(results, signal, date(2026, 12, 1))
            self.assertEqual(len(added), 1)
            self.assertEqual(added[0]["net_return"], 6.5)
            self.assertEqual(live_analysis.sync_paper_results(
                results, signal, date(2026, 12, 1)), [])

    def test_result_without_signal_is_ignored(self):
        with tempfile.TemporaryDirectory() as d:
            signal = Path(d) / "signals.jsonl"
            results = Path(d) / "results.jsonl"
            live_analysis.append_jsonl(results, {
                "result_status": "PARSED", "hipodrom_key": "ADANA",
                "kosu_no": 5, "at_no": 3, "finish_order": 1
            })
            self.assertEqual(live_analysis.sync_paper_results(
                results, signal, date(2026, 12, 1)), [])


if __name__ == "__main__":
    unittest.main()
