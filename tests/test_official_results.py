import sys
import unittest
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "collector"))
import run_loop

FIXTURES = ROOT / "tests" / "fixtures"
DAY = date(2026, 12, 4)
# Real official files from medya-cdn.tjk.org/raporftp/TJKPDF/2026/2026-12-04/CSV/
# (GunlukYarisSonuclari and GunlukYarisProgrami), captured by collector-selftest run 47515037919.
WINNERS = {
    ("ANTALYA", 1): (2, 3.80), ("ANTALYA", 2): (11, 4.40), ("ANTALYA", 3): (10, 4.65),
    ("ANTALYA", 4): (7, 3.10), ("ANTALYA", 5): (5, 9.30), ("ANTALYA", 6): (4, 11.70),
    ("ANTALYA", 7): (3, 2.50),
    ("IZMIR", 1): (4, 8.10), ("IZMIR", 2): (2, 4.35), ("IZMIR", 3): (2, None), ("IZMIR", 4): (2, None),
    ("IZMIR", 5): (4, None), ("IZMIR", 6): (2, None), ("IZMIR", 7): (5, None), ("IZMIR", 8): (9, None),
}


def parse(track):
    program_body = (FIXTURES / f"program_20261204_{track}.csv").read_bytes()
    program_track, program = run_loop.parse_program_csv(program_body, DAY.isoformat())
    assert program_track == track
    body = (FIXTURES / f"result_20261204_{track}.csv").read_bytes()
    return program, run_loop.official_result_rows(body, DAY, track, program)


class OfficialResultCsvTests(unittest.TestCase):
    def test_every_race_parsed_and_winner_matches_ganyan_payout(self):
        for track in ("ANTALYA", "IZMIR"):
            program, rows = parse(track)
            finishers = [r for r in rows if r.get("finish_order") is not None]
            self.assertTrue(finishers)
            self.assertEqual({r["result_status"] for r in finishers}, {"PARSED"}, track)
            self.assertEqual({r["kosu_no"] for r in finishers}, {race for (_, race) in program})
            for race in {r["kosu_no"] for r in finishers}:
                winner = next(r for r in finishers if r["kosu_no"] == race and r["finish_order"] == 1)
                paid = next(r for r in rows if r["kosu_no"] == race and r.get("pool") == "ganyan")
                self.assertEqual(int(paid["combination"]), winner["at_no"], (track, race))
                expected_at_no, expected_odds = WINNERS[(track, race)]
                self.assertEqual(winner["at_no"], expected_at_no, (track, race))
                self.assertEqual(winner["at_no_source"], "PROGRAM_NAME_JOIN")
                if expected_odds is not None:
                    self.assertAlmostEqual(winner["ganyan_final"], expected_odds)
                    self.assertAlmostEqual(float(paid["payout"]), expected_odds)

    def test_finish_positions_and_non_runner(self):
        _, rows = parse("ANTALYA")
        race2 = [r for r in rows if r["kosu_no"] == 2 and r.get("finish_order") is not None]
        # 11 listed horses, MENESSAL is "(Koşmaz)" and is not a finisher.
        self.assertEqual(len(race2), 10)
        self.assertEqual([r["finish_order"] for r in race2], list(range(1, 11)))
        self.assertNotIn("MENESSAL", " ".join(r["horse_name"] for r in race2))
        self.assertEqual(len({r["at_no"] for r in race2}), 10)

    def test_payout_cell_with_stable_note(self):
        _, rows = parse("ANTALYA")
        pools = {(r["kosu_no"], r["pool"], r["combination"]): r["payout"] for r in rows if r.get("pool")}
        self.assertEqual(pools[(1, "uclu", "2/5/6")], "309.20")
        self.assertEqual(pools[(6, "ganyan", "4")], "11.70")
        self.assertEqual(pools[(6, "sirali_ikili", "4/5")], "39.30")
        self.assertEqual(pools[(7, "ganyan", "3")], "2.50")
        self.assertNotIn((3, "ganyan", "2/11/10"), pools)      # 3'LÜ GANYAN is not GANYAN
        self.assertNotIn((3, "ikili", "1/10"), pools)          # PLASE İKİLİ is not İKİLİ

    def test_named_race_header_time_after_name(self):
        # Real 05.12.2026 Adana program line; ADANA-5 was missing from the parsed program.
        line = ("5. Kosu :  H.BASRİ KARABUCAK KOŞUSU 17.00;G 3; 3 ve Yukarı İngilizler; 58.50kg; "
                "60.00 kg; 60.00 kg; 1900m; Kum;;;;Rekor Derece :2.00.00")
        match = run_loop.RACE_HEADER.match(line)
        self.assertEqual((match[1], match[2]), ("5", "17.00"))
        match = run_loop.RACE_HEADER.match("6. Kosu :   17.30;ŞARTLI 4; 2 Yaşlı İngilizler; 57.00kg")
        self.assertEqual((match[1], match[2]), ("6", "17.30"))
        match = run_loop.RACE_HEADER.match("3. Kosu :  19 MAYIS KOŞUSU 21.15;G 2; 1600m")
        self.assertEqual((match[1], match[2]), ("3", "21.15"))
        self.assertIsNone(run_loop.RACE_HEADER.match("6. ÇİFTE Bu koşudan başlar;GANYAN"))
        csv_text = ("Adana;(gün);05/12/2026\n" + line + "\n"
                    "At No;At İsmi;Yaş;Baba;Anne;Kilo;Jokey;Sahip;Antrenör;St;AGF\n"
                    "1;AT BİR;3;X;Y;55;J;S;A;1;%60,00\n")
        track, schedules = run_loop.parse_program_csv(csv_text.encode("utf-8"), "2026-12-05")
        self.assertEqual(schedules[("ADANA", 5)]["post_time"], "17:00")

    def test_wrong_date_or_track_returns_nothing(self):
        body = (FIXTURES / "result_20261204_ANTALYA.csv").read_bytes()
        self.assertEqual(run_loop.official_result_rows(body, date(2026, 12, 5), "ANTALYA"), [])
        self.assertEqual(run_loop.official_result_rows(body, DAY, "IZMIR"), [])

    def test_without_program_only_winner_from_payout(self):
        body = (FIXTURES / "result_20261204_IZMIR.csv").read_bytes()
        rows = run_loop.official_result_rows(body, DAY, "IZMIR")
        winners = [r for r in rows if r.get("finish_order") == 1]
        self.assertTrue(all(r["result_status"] == "PARSED" and r["at_no_source"] == "GANYAN_PAYOUT"
                            for r in winners))
        others = [r for r in rows if (r.get("finish_order") or 1) > 1]
        self.assertTrue(others and all(r["result_status"] == "AT_NO_UNRESOLVED" for r in others))


if __name__ == "__main__":
    unittest.main()
