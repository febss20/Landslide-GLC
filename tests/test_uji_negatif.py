"""Uji benchmark/uji_negatif.py (delapan kerusakan ekspor harus membuat pembanding GAGAL).

Memakai CSV asli sebagai "ekspor yang benar". Tanpa Spark dan tanpa Docker. Dilewati kalau CSV asli tidak ada.
Dijalankan dari akar repositori: python -m unittest tests.test_uji_negatif
"""
import contextlib
import importlib.util
import io
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SUMBER = ROOT / "data" / "raw" / "Global_Landslide_Catalog_Export_rows.csv"

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

spec = importlib.util.spec_from_file_location("uji_negatif", ROOT / "benchmark" / "uji_negatif.py")
un = importlib.util.module_from_spec(spec)
spec.loader.exec_module(un)

NAMA_KERUSAKAN = [
    "ubah_satu_sel", "hapus_satu_baris", "tambah_kolom_tahun", "hapus_kolom_event_time",
    "ratakan_sel_multiline", "kosong_jadi_spasi", "kosong_jadi_nol", "baris_ganda",
]


@unittest.skipUnless(SUMBER.exists(), "CSV sumber tidak ada")
class UjiNegatifPadaCsvAsli(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.header, cls.isi = un.baca(str(SUMBER))

    def test_delapan_kerusakan_dihasilkan_dan_berbeda_dari_aslinya(self):
        daftar = list(un.kerusakan(self.header, self.isi))
        self.assertEqual([n for n, _, _ in daftar], NAMA_KERUSAKAN)
        for nama, h, rows in daftar:
            self.assertTrue(h != self.header or rows != self.isi, nama)

    def test_kerusakan_tidak_mengubah_data_masukan(self):
        salinan = [list(r) for r in self.isi]
        list(un.kerusakan(self.header, self.isi))
        self.assertEqual(self.isi, salinan)

    def test_main_lulus_pada_csv_asli_dan_menyebut_semua_kerusakan(self):
        argv_lama = sys.argv
        try:
            sys.argv = ["uji_negatif.py", "--ekspor", str(SUMBER)]
            with contextlib.redirect_stdout(io.StringIO()) as keluar:
                kode = un.main()
            self.assertEqual(kode, 0)
            teks = keluar.getvalue()
            self.assertIn("HASIL UJI NEGATIF: LULUS", teks)
            for nama in NAMA_KERUSAKAN:
                self.assertIn(nama, teks)
        finally:
            sys.argv = argv_lama


    def test_main_gagal_bila_pembanding_terlalu_longgar(self):
        asli = un.cek.kumpulkan_hasil
        argv_lama = sys.argv
        try:
            # Pembanding palsu yang meloloskan semuanya: setiap kerusakan lolos dan alat harus berkode keluar 1
            un.cek.kumpulkan_hasil = lambda *a, **k: ([("0", "x", True, "")], [])
            sys.argv = ["uji_negatif.py", "--ekspor", str(SUMBER)]
            with contextlib.redirect_stdout(io.StringIO()) as keluar:
                kode = un.main()
            self.assertEqual(kode, 1)
            self.assertIn("LOLOS, SALAH", keluar.getvalue())
            self.assertIn("pembanding terlalu longgar", keluar.getvalue())
        finally:
            un.cek.kumpulkan_hasil = asli
            sys.argv = argv_lama


if __name__ == "__main__":
    unittest.main()
