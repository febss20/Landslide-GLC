"""Uji fungsi murni redis/ekspor.py.

Tanpa Spark, tanpa Docker, dan tanpa server Redis. Ekspor dari Redis yang sungguhan dibuktikan dengan
menjalankan redis/ekspor.py di Compose lalu benchmark/cek_roundtrip.py.
Dijalankan dari akar repo: python -m unittest discover -s tests -v
"""
import csv
import importlib.util
import os
import sys
import tempfile
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from common.kolom import KOLOM_ASLI  # noqa: E402

# Dimuat lewat jalur berkas karena folder redis/ tidak punya __init__.py dan namanya sama dengan pustaka redis-py.
_spec = importlib.util.spec_from_file_location("redis_ekspor_modul", os.path.join(ROOT, "redis", "ekspor.py"))
ekspor = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ekspor)


class UjiBentukBaris(unittest.TestCase):
    def test_field_hilang_diisi_string_kosong_dan_urut_kolom_asli(self):
        baris = ekspor.bentuk_baris({"event_id": "7", "event_title": "judul"})
        self.assertEqual(len(baris), len(KOLOM_ASLI))
        self.assertEqual(baris[KOLOM_ASLI.index("event_id")], "7")
        self.assertEqual(baris[KOLOM_ASLI.index("event_title")], "judul")
        self.assertEqual(baris[KOLOM_ASLI.index("notes")], "")

    def test_field_di_luar_kolom_asli_ditolak(self):
        with self.assertRaises(ValueError):
            ekspor.bentuk_baris({"event_id": "7", "tahun": "2010"})

    def test_nilai_tidak_diubah(self):
        teks = " spasi di tepi \n"
        self.assertEqual(ekspor.bentuk_baris({"event_id": "1", "notes": teks})[KOLOM_ASLI.index("notes")], teks)


class UjiUrutkan(unittest.TestCase):
    def test_urut_numerik_bukan_leksikografis(self):
        isi = [ekspor.bentuk_baris({"event_id": i}) for i in ("10", "2", "100", "1")]
        hasil = [b[KOLOM_ASLI.index("event_id")] for b in ekspor.urutkan(isi)]
        self.assertEqual(hasil, ["1", "2", "10", "100"])


class UjiTulisCsv(unittest.TestCase):
    def test_baca_balik_sama_termasuk_multiline_kutip_dan_utf8(self):
        sulit = 'baris satu\nbaris "dua", koma, Ñandú\n'
        asal = [ekspor.bentuk_baris({"event_id": "1", "event_description": sulit}),
                ekspor.bentuk_baris({"event_id": "2"})]
        with tempfile.TemporaryDirectory() as tmp:
            jalur = os.path.join(tmp, "redis", "glc_redis.csv")
            ekspor.tulis_csv(jalur, asal)
            with open(jalur, "rb") as f:
                mentah = f.read()
            self.assertNotIn(b"\r\n", mentah)
            with open(jalur, encoding="utf-8", newline="") as f:
                baca = list(csv.reader(f))
        self.assertEqual(baca[0], KOLOM_ASLI)
        self.assertEqual(baca[1:], asal)


if __name__ == "__main__":
    unittest.main()
