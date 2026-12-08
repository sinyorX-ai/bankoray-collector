import unittest
from collector.run_loop import parse_ganyan


class MarketWithdrawalsTests(unittest.TestCase):
    def test_withdrawal_markers_do_not_discard_other_prices(self):
        for marker in ("(K)", "K", "-", "", None):
            with self.subTest(marker=marker):
                body = {"data": {"muhtemeller": {"bahisler": [
                    {"B": "GANYAN", "muhtemeller": [
                        {"S1": 1, "G": marker},
                        {"S1": 2, "G": "2,50"},
                    ]}
                ]}}}
                scratched = set()
                self.assertEqual(parse_ganyan(body, scratched), {
                    2: {"ganyan": 2.5, "favori": None}
                })
                self.assertEqual(scratched, {1})
                body["data"]["muhtemeller"]["bahisler"][0]["muhtemeller"][0]["G"] = "bad"
                self.assertIsNone(parse_ganyan(body, set()))
