"""Uji fungsi murni delta/time_travel.py dan parquet/time_travel.py (Q6) tanpa Spark."""
import csv
from pathlib import Path
import tempfile
import unittest

from benchmark import catat
from delta import time_travel as delta_tt
from parquet import time_travel as parquet_tt


def _tulis_q6_contoh(jalur: Path, ubah_fn=None) -> None:
    kol = catat.KOLOM_RESULTS["q6.csv"]
    with jalur.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=kol, lineterminator="\n")
        w.writeheader()
        for sk in ("s1", "s2", "s3", "s4"):
            for st in ("delta", "parquet"):
                for cache, n in (("hangat", 10), ("dingin", 3)):
                    for i in range(1, n + 1):
                        row = {
                            "waktu_utc": "2026-11-21T08:00:00Z",
                            "skenario": sk,
                            "storage": st,
                            "versi_dibaca": "v2_vs_v5",
                            "cache": cache,
                            "ulangan": i,
                            "ms": "1234.567",
                            "selisih_korban": 490,
                            "baris_berubah": 1690,
                            "persiapan_detik": "" if st == "delta" else "0.632",
                            "persiapan_byte": "" if st == "delta" else 3156235,
                        }
                        if ubah_fn:
                            ubah_fn(row)
                        w.writerow(row)


class UjiTimeTravelQ6(unittest.TestCase):
    def test_q6_csv_lengkap_lulus(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "q6.csv"
            _tulis_q6_contoh(p)
            cek = delta_tt.periksa_q6_csv(p)
            self.assertTrue(all(ok for _, ok, _ in cek), f"Seharusnya lulus: {cek}")

    def test_q6_csv_beda_delta_parquet_gagal_k1(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "q6.csv"
            _tulis_q6_contoh(p, lambda r: r.update({"baris_berubah": 0}) if r["storage"] == "parquet" and r["skenario"] == "s1" else None)
            cek = dict((k, ok) for k, ok, _ in delta_tt.periksa_q6_csv(p))
            self.assertFalse(cek["K1 Delta sama dengan Parquet"])

    def test_q6_csv_persiapan_parquet_kosong_gagal_k4(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "q6.csv"
            _tulis_q6_contoh(p, lambda r: r.update({"persiapan_byte": ""}) if r["storage"] == "parquet" and r["skenario"] == "s4" else None)
            cek = dict((k, ok) for k, ok, _ in delta_tt.periksa_q6_csv(p))
            self.assertFalse(cek["K4 persiapan Parquet terisi dan Delta kosong"])

    def test_penolakan_log_di_results(self):
        with self.assertRaises(ValueError):
            delta_tt.validasi_jalur_log(delta_tt.config.RESULTS_DIR / "Q6.log")
        with self.assertRaises(ValueError):
            parquet_tt.validasi_jalur_log(parquet_tt.config.RESULTS_DIR / "Q6.log")


if __name__ == "__main__":
    unittest.main()
