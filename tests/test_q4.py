"""Uji unit fungsi murni Q4 dan P02 (benchmark/q4.py) tanpa Spark dan tanpa Docker."""
import io
from contextlib import redirect_stdout
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from benchmark import catat, q4


class UjiQ4(unittest.TestCase):
    def test_hitung_acuan_s1_csv_dan_skala_faktor(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "s1.csv"
            p.write_text(
                "tahun,landslide_category,fatality_count\n"
                "2010,landslide,5\n"
                "2010,landslide,\n"
                "2010,,2\n"
                "2011,mudslide,\n",
                encoding="utf-8",
            )
            acuan_1 = q4.hitung_acuan_s1_csv(p, faktor=1)
            self.assertEqual(acuan_1[(2010, "landslide")], (2, 5))
            self.assertEqual(acuan_1[(2010, None)], (1, 2))
            self.assertEqual(acuan_1[(2011, "mudslide")], (1, None))

            acuan_10 = q4.hitung_acuan_s1_csv(p, faktor=10)
            self.assertEqual(acuan_10[(2010, "landslide")], (20, 50))
            self.assertEqual(acuan_10[(2011, "mudslide")], (10, None))

    def test_hitung_acuan_s1_nyata_112_kelompok(self):
        s1 = Path(__file__).resolve().parents[1] / "data" / "generated" / "s1.csv"
        if not s1.is_file():
            self.skipTest("data/generated/s1.csv tidak ada")
        acuan = q4.hitung_acuan_s1_csv(s1, faktor=1)
        self.assertEqual(len(acuan), 112)
        self.assertEqual(sum(v[0] for v in acuan.values()), 11033)
        self.assertEqual(sum(v[1] for v in acuan.values() if v[1] is not None), 31061)

    def test_periksa_q4_csv_lulus_dan_kurang_baris_gagal(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(catat, "RESULTS_DIR", Path(tmp)):
            for s in ("s1", "s2", "s3", "s4"):
                for st in ("delta", "parquet"):
                    for i in range(1, 11):
                        catat.tambah_baris("q4.csv", {
                            "waktu_utc": "2026-11-21T04:00:00Z",
                            "skenario": s,
                            "storage": st,
                            "versi": "v0",
                            "cache": "hangat",
                            "ulangan": i,
                            "ms": 120.5,
                            "baris_hasil": 112,
                        })
                    for i in range(1, 4):
                        catat.tambah_baris("q4.csv", {
                            "waktu_utc": "2026-11-21T04:01:00Z",
                            "skenario": s,
                            "storage": st,
                            "versi": "v0",
                            "cache": "dingin",
                            "ulangan": i,
                            "ms": 500.0,
                            "baris_hasil": 112,
                        })
            p = Path(tmp) / "q4.csv"
            hasil = q4.periksa_q4_csv(p, versi_wajib="v0")
            self.assertTrue(all(ok for _, ok, _ in hasil), hasil)

            # Hapus satu baris -> K4 harus GAGAL.
            baris = p.read_text(encoding="utf-8").splitlines()
            p.write_text("\n".join(baris[:-1]) + "\n", encoding="utf-8")
            hasil_kurang = dict((k, ok) for k, ok, _ in q4.periksa_q4_csv(p, versi_wajib="v0"))
            self.assertFalse(hasil_kurang["K4 kelengkapan q4.csv"])

    def test_hitung_konkurensi_task_p02(self):
        tasks = [
            {"launchTime": "2026-11-21T04:00:00.100GMT", "duration": 500},
            {"launchTime": "2026-11-21T04:00:00.200GMT", "duration": 500},
            {"launchTime": "2026-11-21T04:00:00.800GMT", "duration": 200},
        ]
        self.assertEqual(q4.hitung_konkurensi_task(tasks), 2)

    def test_bukti_p02_dan_catat_ditolak_bersamaan(self):
        with redirect_stdout(io.StringIO()), patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as e:
            q4.main(["--skenario", "s4", "--storage", "delta", "--versi", "v0", "--bukti-p02", "--catat"])
        self.assertEqual(e.exception.code, 2)

    def test_log_di_results_ditolak(self):
        with redirect_stdout(io.StringIO()), patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as e:
            q4.main(["--periksa", "results/q4.csv", "--log", "results/salah.log"])
        self.assertEqual(e.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
