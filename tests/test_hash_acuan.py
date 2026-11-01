"""Uji pemeriksa hash acuan (scripts/hash_acuan.py, mode periksa).

Dijalankan dari akar repositori: python -m unittest tests.test_hash_acuan
Memakai CSV mentah di data/raw dan data/acuan/hash_baris_s1.csv. Dilewati kalau berkas itu tidak ada.
"""
import contextlib
import csv
import importlib.util
import io
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SUMBER = ROOT / "data" / "raw" / "Global_Landslide_Catalog_Export_rows.csv"
ACUAN = ROOT / "data" / "acuan" / "hash_baris_s1.csv"

spec = importlib.util.spec_from_file_location("hash_acuan", ROOT / "scripts" / "hash_acuan.py")
hash_acuan = importlib.util.module_from_spec(spec)
spec.loader.exec_module(hash_acuan)


@unittest.skipUnless(SUMBER.exists() and ACUAN.exists(), "CSV sumber atau hash acuan tidak ada")
class UjiPeriksaEkspor(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with SUMBER.open(encoding="utf-8", newline="") as f:
            baris = list(csv.reader(f))
        cls.header, cls.isi = baris[0], baris[1:]

    def jalankan(self, isi, header=None):
        with tempfile.TemporaryDirectory() as tmp:
            jalur = Path(tmp) / "ekspor.csv"
            with jalur.open("w", encoding="utf-8", newline="") as f:
                penulis = csv.writer(f, lineterminator="\n")
                penulis.writerow(header or self.header)
                penulis.writerows(isi)
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as ctx:
                    hash_acuan.periksa_ekspor(jalur, ACUAN)
            return ctx.exception.code

    def test_identik_lulus(self):
        self.assertEqual(self.jalankan(self.isi), 0)

    def test_baris_ganda_gagal(self):
        self.assertEqual(self.jalankan(self.isi + [self.isi[5]]), 1)

    def test_nilai_berubah_gagal(self):
        isi = [list(r) for r in self.isi]
        isi[3][self.header.index("event_title")] += " "
        self.assertEqual(self.jalankan(isi), 1)

    def test_baris_hilang_gagal(self):
        self.assertEqual(self.jalankan(self.isi[:-1]), 1)

    def test_kolom_hilang_gagal(self):
        # event_time kosong di semua record, jadi hash per record tidak berubah. Hanya pemeriksaan header yang menangkapnya.
        i = self.header.index("event_time")
        header = self.header[:i] + self.header[i + 1:]
        isi = [r[:i] + r[i + 1:] for r in self.isi]
        self.assertEqual(self.jalankan(isi, header), 1)

    def test_kolom_tahun_bocor_gagal(self):
        self.assertEqual(self.jalankan([r + ["2000"] for r in self.isi], self.header + ["tahun"]), 1)

    def test_baris_kosong_di_akhir_gagal(self):
        self.assertEqual(self.jalankan(self.isi + [[]]), 1)

    def test_jumlah_kolom_salah_gagal(self):
        isi = [list(r) for r in self.isi]
        isi[7] = isi[7][:-1]
        self.assertEqual(self.jalankan(isi), 1)

    def test_urutan_kolom_berbeda_tetap_lulus(self):
        # Kontrak round-trip membolehkan urutan kolom berbeda. Hash dihitung dari urutan KOLOM_ASLI.
        self.assertEqual(self.jalankan([r[::-1] for r in self.isi], self.header[::-1]), 0)


if __name__ == "__main__":
    unittest.main()
