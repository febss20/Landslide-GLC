"""Uji kontrak T0, semua keluaran CSV berada di folder sementara."""
import csv
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from benchmark import catat, periksa_uas
from common import config, kolom


class T0(unittest.TestCase):
    def test_c01(self):
        self.assertTrue(all(ok for _, ok, _ in periksa_uas.periksa_c01()))

    def test_urutan_rusak(self):
        rusak = list(kolom.KOLOM_BERSIH)
        rusak[0], rusak[1] = rusak[1], rusak[0]
        with patch.object(kolom, "KOLOM_BERSIH", rusak):
            self.assertFalse(periksa_uas.periksa_c01()[0][1])

    def test_jalur(self):
        self.assertEqual(config.jalur_skenario("s4", "delta"), config.HDFS_URI + config.UAS_ROOT + "/s4/delta")
        for bagian in ("../raw", "/glc/raw", "a/../../raw"):
            with self.assertRaises(ValueError):
                config.jalur_skenario("s1", bagian)

    def test_csv(self):
        with tempfile.TemporaryDirectory() as d, patch.object(catat, "RESULTS_DIR", Path(d)):
            baris = dict.fromkeys(catat.KOLOM_RESULTS["load.csv"], "")
            baris["detik"] = 1.23456
            catat.tambah_baris("load.csv", baris)
            catat.tambah_baris("load.csv", baris)
            with (Path(d) / "load.csv").open(newline="", encoding="utf-8") as f:
                isi = list(csv.reader(f))
            self.assertEqual(len(isi), 3)
            self.assertEqual(isi[1][6], "1.235")
            with self.assertRaises(ValueError):
                catat.tambah_baris("load.csv", {"salah": 1})
            (Path(d) / "load.csv").write_text("salah\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                catat.tambah_baris("load.csv", baris)


if __name__ == "__main__":
    unittest.main()
