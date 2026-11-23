"""Uji unit untuk kartu cadangan K1 (benchmark/konkurensi.py) tanpa Spark atau Redis."""
import csv
from pathlib import Path
import tempfile
import unittest

from benchmark import konkurensi


class TestKonkurensiK1(unittest.TestCase):
    def test_uji_gagal_durasi_nol_ditolak(self):
        # Uji gagal K1: durasi 0 harus ditolak (pembagian nol).
        with self.assertRaises(ValueError):
            konkurensi.validasi_parameter(0.0, [1])
        with self.assertRaises(ValueError):
            konkurensi.validasi_parameter(-5.0, [1])
        self.assertEqual(konkurensi.main(["--skenario", "s4", "--storage", "redis", "--klien", "1", "--durasi", "0"]), 1)

    def test_periksa_konkurensi_csv_36_baris_dan_deteksi_qps_salah(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "konkurensi.csv"
            cols = ["waktu_utc", "skenario", "storage", "query", "klien", "durasi_detik", "jumlah_query", "qps", "p50_ms", "p95_ms"]
            rows = []
            for st in ("redis", "delta", "parquet"):
                for q in ("Q1", "Q2g", "Q2n", "Q3"):
                    for k in (1, 10, 50):
                        rows.append({
                            "waktu_utc": "2026-11-21T12:00:00Z", "skenario": "s4", "storage": st,
                            "query": q, "klien": str(k), "durasi_detik": "60.000", "jumlah_query": "120",
                            "qps": "2.000", "p50_ms": "10.000", "p95_ms": "20.000",
                        })
            with p.open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=cols, lineterminator="\n")
                w.writeheader()
                w.writerows(rows)
            self.assertTrue(all(ok for _, ok, _ in konkurensi.periksa_konkurensi_csv(p)))

            # Rusak satu nilai qps -> K2 harus GAGAL.
            rows[0]["qps"] = "99.000"
            with p.open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=cols, lineterminator="\n")
                w.writeheader()
                w.writerows(rows)
            self.assertFalse(all(ok for _, ok, _ in konkurensi.periksa_konkurensi_csv(p)))


if __name__ == "__main__":
    unittest.main()
