"""Uji parquet/muat_skenario.py: bagian murni dan pemeriksaan sumber. Tanpa Spark dan tanpa HDFS."""
import importlib.util
import os
import re
import sys
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

JALUR = os.path.join(ROOT, "parquet", "muat_skenario.py")
# Dimuat lewat jalur berkas karena folder parquet/ tidak punya __init__.py (pola yang sama dengan uji redis loader).
_spec = importlib.util.spec_from_file_location("parquet_muat_skenario_modul", JALUR)
muat = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(muat)


class UjiHarapan(unittest.TestCase):
    def test_angka_per_skenario(self):
        for faktor, baris, korban in ((1, 11033, 31061), (10, 110330, 310610), (50, 551650, 1553050),
                                      (100, 1103300, 3106100)):
            h = muat.harapan_skenario(faktor)
            self.assertEqual((h["baris"], h["korban"]), (baris, korban))
            self.assertEqual((h["baris_asli"], h["korban_asli"], h["partisi"]), (11033, 31061, 21))


class UjiSkema(unittest.TestCase):
    ACUAN = {"event_id": "bigint", "event_date": "timestamp", "tahun": "int", "fatality_count": "int"}

    def test_urutan_diabaikan(self):
        ok, _ = muat.periksa_skema(dict(reversed(list(self.ACUAN.items()))), self.ACUAN)
        self.assertTrue(ok)

    def test_kolom_hilang_ekstra_dan_tipe_salah(self):
        ada = dict(self.ACUAN)
        del ada["tahun"]
        ok, ket = muat.periksa_skema(ada, self.ACUAN)
        self.assertFalse(ok)
        self.assertIn("tahun", ket)
        ok, ket = muat.periksa_skema({**self.ACUAN, "tambahan": "string"}, self.ACUAN)
        self.assertFalse(ok)
        self.assertIn("tambahan", ket)
        ok, ket = muat.periksa_skema({**self.ACUAN, "event_date": "string"}, self.ACUAN)
        self.assertFalse(ok)
        self.assertIn("event_date", ket)


class UjiAturanSumber(unittest.TestCase):
    """Penilaian kode nomor 1 (rubrik bagian 7): CSV hanya dibaca lewat common/baca_csv.py."""

    def baca_kode(self, jalur):
        with open(jalur, encoding="utf-8") as f:
            return f.read()

    def test_tidak_ada_pembacaan_csv_langsung(self):
        pola = re.compile(r"read\.csv|format\(\s*[\"']csv[\"']\s*\)|\.csv\(")
        for berkas in (JALUR, os.path.join(ROOT, "benchmark", "q4.py"), os.path.join(ROOT, "benchmark", "ukuran.py")):
            with self.subTest(berkas=os.path.basename(berkas)):
                self.assertIsNone(pola.search(self.baca_kode(berkas)))

    def test_memakai_baca_csv_bersih_dan_snappy_partisi_tahun(self):
        kode = self.baca_kode(JALUR)
        self.assertIn("baca_csv_bersih", kode)
        self.assertIn('option("compression", "snappy")', kode)
        self.assertIn("partitionBy(KOLOM_TAHUN)", kode)
        self.assertIn('mode("errorifexists")', kode)

    def test_tidak_menulis_ke_results_tanpa_catat_dan_tanpa_vacuum(self):
        for berkas in (JALUR, os.path.join(ROOT, "benchmark", "q4.py"), os.path.join(ROOT, "benchmark", "ukuran.py")):
            kode = self.baca_kode(berkas)
            self.assertNotIn("VACUUM", kode.upper().replace("TANPA VACUUM", ""))
            self.assertIn("--catat", kode)

    def test_penghapusan_setelah_pemeriksaan_sumber(self):
        kode = self.baca_kode(JALUR)
        self.assertLess(kode.index("CSV sumber tidak ada"), kode.index("hapus_jalur(spark, tujuan)"))


if __name__ == "__main__":
    unittest.main()
