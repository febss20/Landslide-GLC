"""Uji common.baca_csv.tulis_csv_ekspor (D26). Butuh pyspark dan Java, jadi dijalankan di container `spark`.

Dilewati otomatis bila pyspark tidak terpasang. Berkas ditulis ke folder sementara.
"""
import csv
import glob
import importlib.util
import os
import sys
import tempfile
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from common.kolom import KOLOM_ASLI, KOLOM_TAHUN  # noqa: E402

ADA_SPARK = importlib.util.find_spec("pyspark") is not None


@unittest.skipUnless(ADA_SPARK, "pyspark tidak terpasang")
class UjiTulisCsvEkspor(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[1]").appName("uji_tulis_csv_ekspor")
                     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def buat_df(self, kolom, nilai="x"):
        return self.spark.createDataFrame([tuple(f"{nilai}{i}" for i, _ in enumerate(kolom))], kolom)

    def test_kolom_hilang_membatalkan_ekspor(self):
        from common.baca_csv import tulis_csv_ekspor
        df = self.buat_df([k for k in KOLOM_ASLI if k != "notes"])
        with tempfile.TemporaryDirectory() as tmp:
            keluar = os.path.join(tmp, "keluar")
            with self.assertRaises(ValueError) as ctx:
                tulis_csv_ekspor(df, keluar)
            self.assertIn("notes", str(ctx.exception))
            self.assertFalse(os.path.exists(keluar), "tidak boleh menulis apa pun saat kolom hilang")

    def test_kolom_tahun_tidak_ikut_diekspor_dan_urutan_asli(self):
        from common.baca_csv import tulis_csv_ekspor
        df = self.buat_df(list(reversed(KOLOM_ASLI)) + [KOLOM_TAHUN])
        with tempfile.TemporaryDirectory() as tmp:
            keluar = os.path.join(tmp, "keluar")
            tulis_csv_ekspor(df, keluar)
            berkas = glob.glob(os.path.join(keluar, "part-*.csv"))
            self.assertEqual(len(berkas), 1)
            with open(berkas[0], encoding="utf-8", newline="") as f:
                baris = list(csv.reader(f))
        self.assertEqual(baris[0], KOLOM_ASLI)
        self.assertNotIn(KOLOM_TAHUN, baris[0])
        self.assertEqual(len(baris), 2)


if __name__ == "__main__":
    unittest.main()
