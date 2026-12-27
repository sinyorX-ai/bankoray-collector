import gzip, sys, tempfile, unittest
from datetime import date
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "collector"))
import archive_results as A
import run_loop


class ArchiveResults(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())

    def call(self, *answers):
        with mock.patch.object(run_loop, "get_bytes", side_effect=list(answers)) as g:
            return A.fetch("https://medya-cdn.tjk.org/raporftp/TJKPDF", self.root, date(2025, 1, 2), "IZMIR"), g

    def test_saves_the_bytes_once(self):
        entry, g = self.call((200, b"sonuc", {}))
        self.assertEqual(entry["durum"], "TAMAM")
        self.assertIn("GunlukYarisSonuclari/02.01.2025", g.call_args[0][0])
        self.assertEqual(gzip.decompress((self.root / "odeme/2025/2025-01-02_IZMIR.csv.gz").read_bytes()), b"sonuc")
        self.assertIsNone(self.call()[0])

    def test_missing_file_is_recorded_as_missing(self):
        n = len(run_loop.HIPODROMES["IZMIR"])
        self.assertEqual(self.call(*[(404, b"", {})] * n)[0]["durum"], "YOK")

    def test_a_refusal_stops_the_run(self):
        for code in (403, 429):
            with self.assertRaises(run_loop.CollectorError):
                self.call((code, b"", {}))


if __name__ == "__main__":
    unittest.main()
