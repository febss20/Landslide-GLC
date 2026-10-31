"""Uji aturan pemetaan redis/loader.py.

Tanpa Spark, tanpa Docker, dan tanpa server Redis. Yang diuji hanya fungsi murni (isi_hash, skor_korban, siapkan).
Pembacaan balik dari Redis yang sungguhan dibuktikan dengan menjalankan redis/loader.py di Compose.
Dijalankan dari akar repo: python -m unittest discover -s tests -v
"""
import importlib.util
import os
import sys
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from common.kolom import KOLOM_ASLI  # noqa: E402

# Dimuat lewat jalur berkas karena folder redis/ tidak punya __init__.py dan namanya sama dengan pustaka redis-py.
_spec = importlib.util.spec_from_file_location("redis_loader_modul", os.path.join(ROOT, "redis", "loader.py"))
loader = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(loader)


def buat_baris(event_id, **ubah):
    r = {k: f"{k}_{event_id}" for k in KOLOM_ASLI}
    r["event_id"] = str(event_id)
    r["fatality_count"] = "3"
    r.update(ubah)
    return r


class UjiIsiHash(unittest.TestCase):
    def test_nilai_kosong_dan_null_tidak_disimpan(self):
        isi = loader.isi_hash(buat_baris(1, notes="", storm_name=None))
        self.assertNotIn("notes", isi)
        self.assertNotIn("storm_name", isi)
        self.assertEqual(len(isi), len(KOLOM_ASLI) - 2)

    def test_spasi_dan_nol_bukan_kosong(self):
        isi = loader.isi_hash(buat_baris(1, notes=" ", injury_count="0"))
        self.assertEqual(isi["notes"], " ")
        self.assertEqual(isi["injury_count"], "0")

    def test_nilai_tidak_diubah(self):
        teks = ' Dua baris\nberikut, "kutip" dan UTF-8: Ñandú '
        self.assertEqual(loader.isi_hash(buat_baris(1, event_description=teks))["event_description"], teks)

    def test_hanya_kolom_asli(self):
        baris = buat_baris(1)
        baris["tahun"] = "2010"
        self.assertEqual(set(loader.isi_hash(baris)), set(KOLOM_ASLI))

    def test_fatality_count_tetap_teks_di_hash(self):
        self.assertEqual(loader.isi_hash(buat_baris(1, fatality_count="12"))["fatality_count"], "12")


class UjiSkorKorban(unittest.TestCase):
    def test_angka_valid(self):
        self.assertEqual(loader.skor_korban("5"), 5.0)
        self.assertEqual(loader.skor_korban("0"), 0.0)
        self.assertEqual(loader.skor_korban("12.5"), 12.5)

    def test_bukan_angka_ditolak(self):
        for nilai in ("abc", "", "nan", "inf", "-inf"):
            with self.subTest(nilai=nilai):
                with self.assertRaises(ValueError):
                    loader.skor_korban(nilai)


class UjiSiapkan(unittest.TestCase):
    def test_hash_satu_per_event_dan_zset_hanya_yang_terisi(self):
        baris = [buat_baris(1, fatality_count="5"), buat_baris(2, fatality_count=""), buat_baris(3, fatality_count=None)]
        hash_per_id, zset = loader.siapkan(baris)
        self.assertEqual(set(hash_per_id), {"1", "2", "3"})
        self.assertEqual(zset, {"1": 5.0})

    def test_event_tanpa_korban_tetap_punya_hash_tanpa_field_itu(self):
        hash_per_id, _ = loader.siapkan([buat_baris(2, fatality_count="")])
        self.assertNotIn("fatality_count", hash_per_id["2"])

    def test_skor_nol_tetap_anggota(self):
        _, zset = loader.siapkan([buat_baris(1, fatality_count="0")])
        self.assertEqual(zset, {"1": 0.0})

    def test_event_id_ganda_ditolak(self):
        with self.assertRaises(ValueError):
            loader.siapkan([buat_baris(1), buat_baris(1)])

    def test_event_id_kosong_ditolak(self):
        with self.assertRaises(ValueError):
            baris = buat_baris(1)
            baris["event_id"] = ""
            loader.siapkan([baris])

    def test_fatality_count_bukan_angka_ditolak_dengan_event_id(self):
        with self.assertRaises(ValueError) as konteks:
            loader.siapkan([buat_baris(7, fatality_count="banyak")])
        self.assertIn("7", str(konteks.exception))


class UjiDataAsli(unittest.TestCase):
    """Pemetaan pada CSV asli: 11.033 HASH dan 9.648 anggota sorted set."""

    SUMBER = os.path.join(ROOT, "data", "raw", "Global_Landslide_Catalog_Export_rows.csv")

    @unittest.skipUnless(os.path.exists(SUMBER), "CSV asli tidak ada")
    def test_hitungan_acuan(self):
        import csv
        with open(self.SUMBER, encoding="utf-8", newline="") as f:
            baris = list(csv.DictReader(f))
        hash_per_id, zset = loader.siapkan(baris)
        self.assertEqual(len(hash_per_id), 11033)
        self.assertEqual(len(zset), 9648)
        self.assertTrue(all("tahun" not in isi for isi in hash_per_id.values()))


if __name__ == "__main__":
    unittest.main()
