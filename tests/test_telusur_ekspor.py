"""Uji scripts/telusur_ekspor.py (penelusuran selisih byte ekspor lawan CSV sumber).

Dijalankan dari akar repositori: python -m unittest tests.test_telusur_ekspor
Kasus kecil memakai teks buatan. Uji pada CSV asli dilewati kalau berkas sumber tidak ada.
"""
import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SUMBER = ROOT / "data" / "raw" / "Global_Landslide_Catalog_Export_rows.csv"

spec = importlib.util.spec_from_file_location("telusur_ekspor", ROOT / "scripts" / "telusur_ekspor.py")
telusur = importlib.util.module_from_spec(spec)
spec.loader.exec_module(telusur)

KECIL = (
    b'event_id,event_description,injury_count\n'
    b'3,"baris satu\nbaris dua, koma",\n'
    b'1,biasa,5\n'
    b'2,"kutip ""dalam""",\n'
)


class UjiBandingkan(unittest.TestCase):
    def test_identik(self):
        self.assertEqual(telusur.bandingkan(KECIL, KECIL)["kesimpulan"], "identik")

    def test_urutan_record_beda_dikenali_walau_ada_sel_multiline(self):
        urut = (
            b'event_id,event_description,injury_count\n'
            b'1,biasa,5\n'
            b'2,"kutip ""dalam""",\n'
            b'3,"baris satu\nbaris dua, koma",\n'
        )
        hasil = telusur.bandingkan(KECIL, urut)
        self.assertEqual(hasil["kesimpulan"], "hanya urutan record")
        self.assertFalse(hasil["urutan_id_sama"])
        self.assertTrue(hasil["ekspor_terurut_numerik"])

    def test_nilai_sel_berubah_berbeda(self):
        diubah = KECIL.replace(b"biasa", b"biasA")
        self.assertEqual(telusur.bandingkan(KECIL, diubah)["kesimpulan"], "berbeda")

    def test_kutip_berbeda_walau_isi_sel_sama_dianggap_berbeda(self):
        berkutip = KECIL.replace(b",biasa,", b',"biasa",')
        hasil = telusur.bandingkan(KECIL, berkutip)
        self.assertEqual(hasil["kesimpulan"], "berbeda")
        self.assertFalse(hasil["byte_sama"])

    def test_akhir_baris_crlf_berbeda(self):
        crlf = KECIL.replace(b"\n", b"\r\n")
        self.assertEqual(telusur.bandingkan(KECIL, crlf)["kesimpulan"], "berbeda")

    def test_record_hilang_berbeda(self):
        kurang = KECIL.replace(b'1,biasa,5\n', b"")
        hasil = telusur.bandingkan(KECIL, kurang)
        self.assertEqual(hasil["kesimpulan"], "berbeda")
        self.assertFalse(hasil["himpunan_id_sama"])


@unittest.skipUnless(SUMBER.exists(), "CSV sumber tidak ada")
class UjiPadaCsvAsli(unittest.TestCase):
    def test_sumber_lawan_dirinya_identik(self):
        data = SUMBER.read_bytes()
        hasil = telusur.bandingkan(data, data)
        self.assertEqual(hasil["kesimpulan"], "identik")
        self.assertEqual(hasil["ukuran_sumber"], 8479717)

    def test_sumber_ditulis_ulang_urut_id_himpunan_id_tetap(self):
        import csv
        import io
        data = SUMBER.read_bytes()
        isi = data.decode("utf-8")
        baris = list(csv.reader(io.StringIO(isi, newline="")))
        keluar = io.StringIO(newline="")
        w = csv.writer(keluar, lineterminator="\n")
        w.writerow(baris[0])
        w.writerows(sorted(baris[1:], key=lambda b: int(b[2])))
        hasil = telusur.bandingkan(data, keluar.getvalue().encode("utf-8"))
        # Penulisan ulang dengan pustaka csv bisa mengubah kutip. Yang diuji: himpunan id dan jumlah record tetap sama.
        self.assertTrue(hasil["himpunan_id_sama"])
        self.assertTrue(hasil["ekspor_terurut_numerik"])


if __name__ == "__main__":
    unittest.main()
