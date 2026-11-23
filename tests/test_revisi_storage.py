"""Uji fungsi murni delta/revisi.py (T4b), parquet/revisi.py (T4c), dan parquet/salin_versi.py tanpa Spark."""
import unittest

from delta import revisi as delta_revisi
from parquet import revisi as parquet_revisi
from parquet import salin_versi


class UjiRevisiStorage(unittest.TestCase):
    def test_urai_putaran_sah_dan_tolak_tidak_berurutan(self):
        self.assertEqual(delta_revisi.urai_putaran("semua"), ["r1", "r2", "r3", "r4", "r5"])
        self.assertEqual(delta_revisi.urai_putaran("r1,r2"), ["r1", "r2"])
        self.assertEqual(delta_revisi.urai_putaran("r3,r4,r5"), ["r3", "r4", "r5"])
        for buruk in ("", "r6", "r3,r2", "r2,r2"):
            with self.assertRaises(ValueError):
                delta_revisi.urai_putaran(buruk)

    def test_kondisi_merge_memuat_literal_tahun_terurut(self):
        kondisi = delta_revisi.susun_kondisi_merge([2015, 2010, 2010, 2007])
        self.assertEqual(kondisi, "t.event_id = k.event_id AND t.tahun IN (2007, 2010, 2015)")
        with self.assertRaises(ValueError):
            delta_revisi.susun_kondisi_merge([])

    def test_penolakan_terkumpul_di_tabel_utama(self):
        delta_revisi.validasi_opsi("tersebar", "utama")
        delta_revisi.validasi_opsi("terkumpul", "q5_terkumpul")
        with self.assertRaises(ValueError):
            delta_revisi.validasi_opsi("terkumpul", "utama")

    def test_jalur_koreksi_dan_catat_q5_terkumpul_hanya_r3_r5(self):
        self.assertTrue(delta_revisi.jalur_koreksi_putaran("s1", "r1", "terkumpul").endswith("/s1/koreksi/r1"))
        self.assertTrue(delta_revisi.jalur_koreksi_putaran("s1", "r2", "terkumpul").endswith("/s1/koreksi/r2"))
        self.assertTrue(delta_revisi.jalur_koreksi_putaran("s1", "r3", "terkumpul").endswith("/s1/koreksi_terkumpul/r3"))
        self.assertFalse(delta_revisi.boleh_catat_q5("r1", "terkumpul"))
        self.assertFalse(delta_revisi.boleh_catat_q5("r2", "terkumpul"))
        self.assertTrue(delta_revisi.boleh_catat_q5("r3", "terkumpul"))
        self.assertTrue(delta_revisi.boleh_catat_q5("r1", "tersebar"))

    def test_jalur_tabel_parquet_dan_antara(self):
        self.assertTrue(parquet_revisi.jalur_tabel_parquet("s2", "utama").endswith("/s2/parquet"))
        self.assertTrue(parquet_revisi.jalur_tabel_parquet("s2", "q5_terkumpul").endswith("/s2/q5_terkumpul/parquet"))
        self.assertTrue(parquet_revisi.jalur_antara_root("s2", "utama").endswith("/s2/parquet_antara"))
        self.assertTrue(parquet_revisi.jalur_antara_root("s2", "q5_terkumpul").endswith("/s2/q5_terkumpul/parquet_antara"))

    def test_penolakan_log_di_results(self):
        with self.assertRaises(ValueError):
            delta_revisi.validasi_jalur_log(delta_revisi.config.RESULTS_DIR / "T4b.log")
        with self.assertRaises(ValueError):
            salin_versi.validasi_jalur_log(salin_versi.config.RESULTS_DIR / "Q6_salin.log")


if __name__ == "__main__":
    unittest.main()
