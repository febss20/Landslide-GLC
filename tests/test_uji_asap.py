"""Uji fungsi murni benchmark/uji_asap.py. Tanpa Spark, tanpa Docker, tanpa Redis.
Dijalankan dari akar repo: python -m unittest discover -s tests -v
"""
import os
import sys
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from benchmark import uji_asap as u  # noqa: E402
from common.kolom import KOLOM_ASLI  # noqa: E402


def rec(**ubah):
    r = {k: f"{k}_x" for k in KOLOM_ASLI}
    r.update(ubah)
    return u.normalisasi(r)


class UjiNormalisasi(unittest.TestCase):
    def test_null_jadi_kosong_dan_spasi_tetap(self):
        n = u.normalisasi({"event_id": "1", "notes": None, "storm_name": " "})
        self.assertEqual(n["notes"], "")
        self.assertEqual(n["storm_name"], " ")
        self.assertEqual(list(n), KOLOM_ASLI)

    def test_kolom_tahun_tidak_ikut(self):
        self.assertNotIn("tahun", u.normalisasi({"event_id": "1", "tahun": "2010"}))


class UjiLookup(unittest.TestCase):
    def test_identik_lulus(self):
        ok, _ = u.bandingkan_lookup("1", {"Delta": rec(), "Parquet": rec(), "Redis": rec()})
        self.assertTrue(ok)

    def test_satu_kolom_beda_gagal_dan_menyebut_kolom(self):
        ok, ket = u.bandingkan_lookup("1", {"Delta": rec(), "Parquet": rec(), "Redis": rec(notes="lain")})
        self.assertFalse(ok)
        self.assertIn("notes", ket)
        self.assertIn("Redis", ket)

    def test_spasi_beda_dengan_kosong(self):
        ok, _ = u.bandingkan_lookup("1", {"Delta": rec(notes=""), "Parquet": rec(notes=""), "Redis": rec(notes=" ")})
        self.assertFalse(ok)

    def test_tidak_ditemukan_gagal(self):
        ok, ket = u.bandingkan_lookup("1", {"Delta": rec(), "Parquet": rec(), "Redis": None})
        self.assertFalse(ok)
        self.assertIn("Redis", ket)

    def test_field_kosong_di_redis_setara_null(self):
        a = rec(fatality_count="")
        ok, _ = u.bandingkan_lookup("236", {"Delta": a, "Parquet": a, "Redis": u.normalisasi({k: v for k, v in a.items() if v != ""})})
        self.assertTrue(ok)


def top(*pasangan):
    return [(str(i), float(s)) for i, s in pasangan]


DASAR = top((1, 50), (2, 40), (3, 30), (4, 20), (5, 10))


class UjiTop(unittest.TestCase):
    def test_sama_lulus(self):
        ok, _ = u.bandingkan_top({"Delta": DASAR, "Parquet": DASAR, "Redis": DASAR}, {"5"}, jumlah=5)
        self.assertTrue(ok)

    def test_skor_beda_gagal(self):
        salah = top((1, 50), (2, 40), (3, 30), (4, 20), (5, 9))
        ok, _ = u.bandingkan_top({"Delta": DASAR, "Parquet": DASAR, "Redis": salah}, {"5"}, jumlah=5)
        self.assertFalse(ok)

    def test_id_di_atas_batas_beda_gagal(self):
        salah = top((1, 50), (9, 40), (3, 30), (4, 20), (5, 10))
        ok, _ = u.bandingkan_top({"Delta": DASAR, "Parquet": DASAR, "Redis": salah}, {"5"}, jumlah=5)
        self.assertFalse(ok)

    def test_seri_di_batas_urutan_beda_boleh(self):
        a = top((1, 50), (2, 40), (3, 30), (4, 20), (5, 10))
        b = top((1, 50), (2, 40), (3, 30), (4, 20), (6, 10))
        ok, _ = u.bandingkan_top({"Delta": a, "Parquet": a, "Redis": b}, {"5", "6"}, jumlah=5)
        self.assertTrue(ok)

    def test_seri_di_batas_id_asing_gagal(self):
        b = top((1, 50), (2, 40), (3, 30), (4, 20), (99, 10))
        ok, _ = u.bandingkan_top({"Delta": DASAR, "Parquet": DASAR, "Redis": b}, {"5", "6"}, jumlah=5)
        self.assertFalse(ok)

    def test_jumlah_kurang_gagal(self):
        ok, _ = u.bandingkan_top({"Delta": DASAR, "Parquet": DASAR, "Redis": DASAR[:4]}, {"5"}, jumlah=5)
        self.assertFalse(ok)


class UjiLog(unittest.TestCase):
    def test_results_ditolak(self):
        self.assertFalse(u.jalur_log_aman("results/uji_asap.log"))
        self.assertFalse(u.jalur_log_aman("/app/results/x/uji.log"))

    def test_docs_bukti_diterima(self):
        self.assertTrue(u.jalur_log_aman("docs/bukti/uji_asap.log"))


if __name__ == "__main__":
    unittest.main()
