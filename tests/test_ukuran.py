"""Uji bagian murni benchmark/ukuran.py (tanpa Spark dan tanpa Redis)."""
import os
import sys
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from benchmark import catat, ukuran  # noqa: E402


def gagal(baris):
    return [n for n, ok, _ in ukuran.periksa_baris(baris) if not ok]


class UjiUkuran(unittest.TestCase):
    def delta(self, **ubah):
        b = ukuran.baris_hdfs("s1", "delta", "v0", total_byte=4_400_000, total_file=24, log_byte=40_000, log_file=3,
                              csv_byte=8_000_000)
        b.update(ubah)
        return b

    def test_delta_menghitung_data_log_dan_rasio(self):
        b = self.delta()
        self.assertEqual(b["byte_data"], 4_360_000)
        self.assertEqual(b["byte_log"], 40_000)
        self.assertEqual(b["jumlah_file"], 21)
        self.assertAlmostEqual(b["rasio_csv"], 0.55)
        self.assertEqual(gagal(b), [])

    def test_baris_cocok_dengan_skema_ukuran_csv(self):
        for b in (self.delta(), ukuran.baris_redis("s4", "v0", 2_000_000_000, 1_100_000, 8e8)):
            catat.siapkan_baris(catat.SKEMA["ukuran.csv"], b)  # tidak boleh melempar

    def test_parquet_tidak_boleh_punya_log(self):
        b = ukuran.baris_hdfs("s1", "parquet", "v0", 4_300_000, 21, 0, 0, 8_000_000)
        self.assertEqual(gagal(b), [])
        b["byte_log"] = 10
        b["byte_data"] = b["byte_total"] - 10
        self.assertEqual(gagal(b), ["Parquet tidak punya _delta_log"])

    def test_delta_tanpa_log_gagal(self):
        b = ukuran.baris_hdfs("s1", "delta", "v0", 4_300_000, 21, 0, 0, 8_000_000)
        self.assertIn("Delta punya _delta_log", gagal(b))

    def test_csv_tidak_terbaca_gagal(self):
        b = ukuran.baris_hdfs("s1", "delta", "v0", 4_400_000, 24, 40_000, 3, None)
        self.assertIn("Ukuran CSV sumber di HDFS terbaca", gagal(b))
        self.assertIsNone(b["rasio_csv"])

    def test_ukuran_nol_gagal(self):
        b = ukuran.baris_hdfs("s1", "parquet", "v0", 0, 0, 0, 0, 8_000_000)
        self.assertIn("Ukuran total lebih dari 0", gagal(b))
        self.assertIn("Ada file data", gagal(b))

    def test_rasio_yang_diubah_terdeteksi(self):
        self.assertIn("Rasio sama dengan byte_total / byte_csv_sumber", gagal(self.delta(rasio_csv=0.9)))

    def test_redis(self):
        b = ukuran.baris_redis("s1", "v0", 28_000_000, 11_034, 8_479_717)
        self.assertEqual(b["byte_total"], 28_000_000)
        self.assertEqual(b["jumlah_kunci"], 11_034)
        self.assertIsNone(b["byte_data"])
        self.assertEqual(gagal(b), [])
        self.assertIn("Database UAS berisi kunci", gagal(ukuran.baris_redis("s1", "v0", 1, 0, 1)))

    def test_tahap_valid(self):
        self.assertTrue(ukuran.tahap_valid("delta", "r3"))
        self.assertTrue(ukuran.tahap_valid("redis", "r5"))
        self.assertFalse(ukuran.tahap_valid("redis", "r3"))
        self.assertFalse(ukuran.tahap_valid("parquet", "v5"))

    def test_rasio_nol_aman(self):
        self.assertIsNone(ukuran.hitung_rasio(10, 0))
        self.assertIsNone(ukuran.hitung_rasio(10, None))


if __name__ == "__main__":
    unittest.main()
