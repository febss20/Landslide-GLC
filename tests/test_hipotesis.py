"""Uji unit untuk kartu H: benchmark/ringkas.py dan benchmark/nilai_hipotesis.py."""
import csv
from pathlib import Path
import shutil
import tempfile
import unittest

from benchmark import nilai_hipotesis, ringkas

ROOT = Path(__file__).resolve().parents[1]


class TestRingkasDanHipotesis(unittest.TestCase):
    def test_persentil_peringkat_terdekat_10_ulangan(self):
        # Bagian 2.4: dengan 10 ulangan, p50 adalah nilai ke-5 dan p95 adalah nilai ke-10 (nilai terbesar).
        data = [10, 2, 8, 4, 6, 1, 9, 3, 7, 5]
        self.assertEqual(ringkas.persentil_peringkat(data, 50), 5.0)
        self.assertEqual(ringkas.persentil_peringkat(data, 95), 10.0)
        # Dengan 3 ulangan dingin: p50 nilai ke-2, p95 nilai ke-3.
        self.assertEqual(ringkas.persentil_peringkat([30.0, 10.0, 20.0], 50), 20.0)
        self.assertEqual(ringkas.persentil_peringkat([30.0, 10.0, 20.0], 95), 30.0)

    def test_pemanasan_dan_startup_tidak_masuk_ringkasan(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            with (d / "q1_q3.csv").open("w", encoding="utf-8", newline="") as f:
                w = csv.writer(f, lineterminator="\n")
                w.writerow(["waktu_utc", "skenario", "storage", "query", "parameter", "cache", "ulangan", "ms", "baris_hasil"])
                w.writerow(["2026-11-21T00:00:00Z", "s1", "delta", "Q1", "4924", "startup", "1", "9999.000", "1"])
                w.writerow(["2026-11-21T00:00:00Z", "s1", "delta", "Q1", "4924", "pemanasan", "1", "8888.000", "1"])
                for i in range(1, 11):
                    w.writerow(["2026-11-21T00:00:00Z", "s1", "delta", "Q1", "4924", "hangat", str(i), f"{i * 10:.3f}", "1"])
            baris = ringkas.hitung_ringkasan(d)
            self.assertEqual(len(baris), 1)
            self.assertEqual(baris[0]["n"], "10")
            self.assertEqual(baris[0]["p50_ms"], "50.000")
            self.assertEqual(baris[0]["p95_ms"], "100.000")

    def test_uji_gagal_ubah_ms_q1_q3_membuat_periksa_ringkasan_gagal(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            for nama in ("q1_q3.csv", "q4.csv", "q6.csv"):
                sumber = ROOT / "results" / nama
                if sumber.is_file():
                    shutil.copy2(sumber, d / nama)
            if not (d / "q1_q3.csv").is_file():
                self.skipTest("results/q1_q3.csv belum tersedia")
            out_r = d / "ringkasan.csv"
            self.assertEqual(ringkas.main(["--results-dir", str(d), "--keluaran", str(out_r)]), 0)
            self.assertTrue(all(ok for _, ok, _ in ringkas.periksa_ringkasan(d, out_r)))

            # Uji gagal kartu H: ubah satu nilai ms di salinan q1_q3.csv tanpa membuat ulang ringkasan.csv.
            with (d / "q1_q3.csv").open(encoding="utf-8", newline="") as f:
                rows = list(csv.DictReader(f))
            for r in rows:
                if r["cache"] == "hangat":
                    r["ms"] = "99999.999"
                    break
            with (d / "q1_q3.csv").open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0].keys()), lineterminator="\n")
                w.writeheader()
                w.writerows(rows)
            hasil = ringkas.periksa_ringkasan(d, out_r)
            self.assertFalse(all(ok for _, ok, _ in hasil))

    def test_hipotesis_belum_bisa_dinilai_saat_folder_kosong(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            hasil = nilai_hipotesis.evaluasi_semua(d)
            for h in hasil:
                self.assertEqual(h["status"], "Belum bisa dinilai")


if __name__ == "__main__":
    unittest.main()
