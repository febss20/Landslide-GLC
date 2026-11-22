"""Uji bagian murni benchmark/q4.py (tanpa Spark)."""
import os
import sys
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from benchmark import q4  # noqa: E402


def hasil_s1(kelompok=112, jumlah=11033, korban=31061):
    """Data buatan: kelompok baris dengan jumlah dan korban dibagi rata, sisanya di baris pertama."""
    rata_j, rata_k = divmod(jumlah, kelompok)[0], divmod(korban, kelompok)[0]
    baris = [(2000 + i, "landslide", rata_j, rata_k) for i in range(kelompok)]
    t, k, j, kor = baris[0]
    baris[0] = (t, k, j + jumlah - rata_j * kelompok, kor + korban - rata_k * kelompok)
    return baris


def nama_gagal(daftar):
    return [n for n, ok, _ in daftar if ok is False]


class UjiQ4(unittest.TestCase):
    def test_putaran_dari_teks(self):
        self.assertEqual(q4.normalisasi_putaran(None), 0)
        self.assertEqual(q4.normalisasi_putaran(""), 0)
        self.assertEqual(q4.normalisasi_putaran("  \n"), 0)
        self.assertEqual(q4.normalisasi_putaran("5"), 5)
        self.assertEqual(q4.normalisasi_putaran("r3\n"), 3)
        with self.assertRaises(ValueError):
            q4.normalisasi_putaran("belum")

    def test_s1_v0_lulus(self):
        self.assertEqual(nama_gagal(q4.periksa_hasil(hasil_s1(), 1, "v0")), [])

    def test_s4_v0_lulus_dengan_faktor(self):
        self.assertEqual(nama_gagal(q4.periksa_hasil(hasil_s1(jumlah=1103300, korban=3106100), 100, "v0")), [])

    def test_jumlah_kelompok_salah_gagal(self):
        self.assertIn("Jumlah kelompok tahun x kategori", nama_gagal(q4.periksa_hasil(hasil_s1(kelompok=111), 1, "v0")))

    def test_total_kejadian_salah_gagal(self):
        self.assertIn("Total kejadian", nama_gagal(q4.periksa_hasil(hasil_s1(jumlah=11032), 1, "v0")))

    def test_faktor_salah_gagal(self):
        # data S1 dibaca sebagai S2: total harus 110.330
        self.assertIn("Total kejadian", nama_gagal(q4.periksa_hasil(hasil_s1(), 10, "v0")))

    def test_korban_v0_salah_gagal_dan_null_dianggap_nol(self):
        self.assertIn("Total korban v0", nama_gagal(q4.periksa_hasil(hasil_s1(korban=31060), 1, "v0")))
        hasil = hasil_s1()
        hasil[1] = (hasil[1][0], hasil[1][1], hasil[1][2], None)
        self.assertIn("Total korban v0", nama_gagal(q4.periksa_hasil(hasil, 1, "v0")))

    def test_v5_tidak_memeriksa_korban_tetapi_melaporkan_dilewati(self):
        daftar = q4.periksa_hasil(hasil_s1(korban=99999), 1, "v5")
        self.assertEqual(nama_gagal(daftar), [])
        self.assertIn(None, [ok for _, ok, _ in daftar])


if __name__ == "__main__":
    unittest.main()
