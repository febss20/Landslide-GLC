"""Uji pembanding benchmark/cek_roundtrip.py.

Tanpa Spark dan tanpa Docker. Semua berkas dan laporan ditulis ke folder sementara, tidak pernah ke docs/bukti.
Dijalankan dari akar repo: python -m unittest discover -s tests -v
"""
import contextlib
import csv
import io
import os
import sys
import tempfile
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from benchmark import cek_roundtrip as cek  # noqa: E402
from common.kolom import KOLOM_ASLI  # noqa: E402

SUMBER_ASLI = os.path.join(ROOT, "data", "raw", "Global_Landslide_Catalog_Export_rows.csv")
ACUAN_HASH = os.path.join(ROOT, "data", "acuan", "hash_baris_s1.csv")


def buat_baris(event_id, **ubah):
    r = {k: f"{k}_{event_id}" for k in KOLOM_ASLI}
    r["event_id"] = str(event_id)
    r.update(ubah)
    return r


def tulis_csv(jalur, baris, header=None):
    header = header or KOLOM_ASLI
    with open(jalur, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        for r in baris:
            w.writerow([r.get(k, "") for k in header])


def sampel():
    return [
        buat_baris(1, event_description="baris satu\nbaris dua", fatality_count="5"),
        buat_baris(2, fatality_count="", notes=""),
        buat_baris(3, event_title="Pelabuhan \"Utama\", Medan", location_description="Kota Gunung é"),
    ]


class DasarUji(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name
        self.sumber = os.path.join(self.dir, "sumber.csv")
        tulis_csv(self.sumber, sampel())

    def tearDown(self):
        self._tmp.cleanup()

    def ekspor(self, baris, nama="ekspor.csv", header=None):
        jalur = os.path.join(self.dir, nama)
        tulis_csv(jalur, baris, header)
        return jalur

    def cek(self, ekspor, n=3, ml=1, sumber=None):
        """Kembalikan dict nomor pemeriksaan -> lulus, tanpa menulis laporan."""
        s = cek.baca_csv(sumber or self.sumber)
        e = cek.baca_csv(ekspor)
        hasil, _ = cek.kumpulkan_hasil(s, e, n, ml)
        return {no: ok for no, _, ok, _ in hasil}

    def kode(self, ekspor, n=3, ml=1, sumber=None, laporan=None):
        with contextlib.redirect_stdout(io.StringIO()) as out:
            kode = cek.jalankan_cek(sumber or self.sumber, ekspor, "uji", n, ml, laporan)
        self.out = out.getvalue()
        return kode


class KasusKontrak(DasarUji):
    """Delapan kasus yang diminta docs/kontrak-roundtrip.md."""

    def test_1_identik_lulus(self):
        self.assertEqual(self.kode(self.ekspor(sampel())), 0)
        self.assertTrue(all(self.cek(self.ekspor(sampel())).values()))

    def test_2_nilai_berubah_gagal_dan_menyebut_kolom(self):
        b = sampel()
        b[0]["fatality_count"] = "6"
        self.assertEqual(self.kode(self.ekspor(b)), 1)
        hasil = self.cek(self.ekspor(b))
        self.assertFalse(hasil["5"])
        self.assertIn("fatality_count", self.out)
        self.assertIn("event_id 1", self.out)

    def test_3_baris_hilang_gagal(self):
        e = self.ekspor(sampel()[:2])
        self.assertEqual(self.kode(e), 1)
        hasil = self.cek(e)
        self.assertFalse(hasil["2"])
        self.assertFalse(hasil["3"])

    def test_4_kosong_menjadi_teks_gagal(self):
        b = sampel()
        b[1]["fatality_count"] = "0"
        e = self.ekspor(b)
        self.assertEqual(self.kode(e), 1)
        hasil = self.cek(e)
        self.assertFalse(hasil["5"])
        self.assertFalse(hasil["7"])

    def test_5_sel_multiline_berubah_gagal(self):
        b = sampel()
        b[0]["event_description"] = "baris satu baris dua"
        e = self.ekspor(b)
        self.assertEqual(self.kode(e), 1)
        hasil = self.cek(e)
        self.assertFalse(hasil["5"])
        self.assertFalse(hasil["6"])

    def test_6_urutan_kolom_berbeda_lulus(self):
        e = self.ekspor(sampel(), header=list(reversed(KOLOM_ASLI)))
        self.assertEqual(self.kode(e), 0)

    def test_7_folder_part_lulus(self):
        folder = os.path.join(self.dir, "keluar")
        os.makedirs(folder)
        b = sampel()
        tulis_csv(os.path.join(folder, "part-00000-a.csv"), b[:2])
        tulis_csv(os.path.join(folder, "part-00001-a.csv"), b[2:])
        open(os.path.join(folder, "_SUCCESS"), "w").close()
        self.assertEqual(self.kode(folder), 0)

    def test_8_header_salah_gagal(self):
        # kolom hilang
        h = [k for k in KOLOM_ASLI if k != "notes"]
        e = self.ekspor(sampel(), "hilang.csv", header=h)
        self.assertEqual(self.kode(e), 1)
        self.assertFalse(self.cek(e)["0"])
        self.assertIn("notes", self.out)
        # nama salah
        h = ["catatan" if k == "notes" else k for k in KOLOM_ASLI]
        b = [dict(r, catatan=r["notes"]) for r in sampel()]
        e = self.ekspor(b, "salah.csv", header=h)
        self.assertEqual(self.kode(e), 1)
        self.assertFalse(self.cek(e)["0"])


class KasusTambahan(DasarUji):
    def test_kolom_tahun_bocor_gagal(self):
        b = [dict(r, tahun="2010") for r in sampel()]
        e = self.ekspor(b, header=KOLOM_ASLI + ["tahun"])
        self.assertEqual(self.kode(e), 1)
        self.assertFalse(self.cek(e)["0"])
        self.assertIn("tahun", self.out)

    def test_kolom_kosong_seluruhnya_hilang_tetap_gagal(self):
        # event_time kosong di semua baris: hash sama, tetapi header tidak boleh kehilangan kolom
        s = [dict(r, event_time="") for r in sampel()]
        tulis_csv(self.sumber, s)
        h = [k for k in KOLOM_ASLI if k != "event_time"]
        e = self.ekspor(s, header=h)
        self.assertEqual(self.kode(e), 1)

    def test_id_ganda_gagal_dan_menyebut_id(self):
        b = sampel() + [sampel()[1]]
        e = self.ekspor(b)
        self.assertEqual(self.kode(e), 1)
        self.assertFalse(self.cek(e)["4"])
        self.assertIn("(contoh ['2'])", self.out)

    def test_baris_kosong_gagal(self):
        e = self.ekspor(sampel())
        with open(e, "r", encoding="utf-8", newline="") as f:
            isi = f.read()
        pos = isi.index("\n2,") if "\n2," in isi else None
        # sisipkan baris kosong fisik di antara header dan record pertama
        akhir_header = isi.index("\n") + 1
        with open(e, "w", encoding="utf-8", newline="") as f:
            f.write(isi[:akhir_header] + "\n" + isi[akhir_header:])
        self.assertEqual(self.kode(e), 1)
        self.assertFalse(self.cek(e)["0"])
        self.assertIn("Baris kosong", self.out)

    def test_jumlah_kolom_salah_gagal(self):
        e = self.ekspor(sampel())
        with open(e, "a", encoding="utf-8", newline="") as f:
            f.write("9,hanya,tiga\n")
        self.assertEqual(self.kode(e), 1)
        self.assertIn("Jumlah kolom salah", self.out)

    def test_spasi_bukan_kosong(self):
        b = sampel()
        b[1]["notes"] = " "
        e = self.ekspor(b)
        hasil = self.cek(e)
        self.assertFalse(hasil["7"])
        self.assertFalse(hasil["5"])

    def test_jumlah_multiline_wajib_sama_dengan_diharapkan(self):
        e = self.ekspor(sampel())
        self.assertTrue(self.cek(e, ml=1)["6"])
        self.assertFalse(self.cek(e, ml=7)["6"])
        # tanpa multiline di kedua sisi tidak boleh lulus bila diharapkan 7
        polos = [dict(r, event_description="polos") for r in sampel()]
        tulis_csv(self.sumber, polos)
        self.assertFalse(self.cek(self.ekspor(polos), ml=7)["6"])

    def test_jumlah_sumber_harus_sama_dengan_acuan(self):
        self.assertFalse(self.cek(self.ekspor(sampel()), n=11033)["1"])

    def test_header_antar_part_harus_sama(self):
        folder = os.path.join(self.dir, "keluar")
        os.makedirs(folder)
        b = sampel()
        tulis_csv(os.path.join(folder, "part-00000.csv"), b[:2])
        tulis_csv(os.path.join(folder, "part-00001.csv"), b[2:], header=list(reversed(KOLOM_ASLI)))
        self.assertEqual(self.kode(folder), 1)
        self.assertIn("Header part-00001.csv berbeda", self.out)

    def test_folder_tanpa_part_adalah_galat(self):
        folder = os.path.join(self.dir, "kosong")
        os.makedirs(folder)
        with self.assertRaises(cek.GalatRoundtrip):
            self.kode(folder)

    def test_part_kosong_adalah_galat(self):
        folder = os.path.join(self.dir, "keluar")
        os.makedirs(folder)
        open(os.path.join(folder, "part-00000.csv"), "w").close()
        with self.assertRaises(cek.GalatRoundtrip):
            self.kode(folder)

    def test_jalur_tidak_ada_adalah_galat(self):
        with self.assertRaises(cek.GalatRoundtrip):
            self.kode(os.path.join(self.dir, "tidak_ada.csv"))

    def test_bukan_utf8_adalah_galat(self):
        e = os.path.join(self.dir, "latin1.csv")
        with open(e, "wb") as f:
            f.write(",".join(KOLOM_ASLI).encode() + b"\n" + b"\xe9" * 5 + b"\n")
        with self.assertRaises(cek.GalatRoundtrip):
            self.kode(e)

    def test_laporan_ditulis_ke_jalur_yang_diminta_saja(self):
        laporan = os.path.join(self.dir, "sub", "roundtrip_uji.md")
        sebelum = set(os.listdir(os.path.join(ROOT, "docs", "bukti")))
        self.assertEqual(self.kode(self.ekspor(sampel()), laporan=laporan), 0)
        with open(laporan, encoding="utf-8") as f:
            isi = f.read()
        self.assertIn("**LULUS**", isi)
        self.assertEqual(set(os.listdir(os.path.join(ROOT, "docs", "bukti"))), sebelum)

    def test_tanpa_laporan_tidak_menulis_apa_apa(self):
        e = self.ekspor(sampel())
        cwd = os.getcwd()
        os.chdir(self.dir)
        try:
            before = set(os.listdir("."))
            self.kode(e)
            self.assertEqual(set(os.listdir(".")), before)
        finally:
            os.chdir(cwd)

    def test_jalur_laporan_relatif_dihitung_dari_akar_repo(self):
        cwd = os.getcwd()
        os.chdir(self.dir)
        try:
            self.assertEqual(cek.jalur_laporan("docs/bukti/x.md", "a"), os.path.join(ROOT, "docs/bukti/x.md"))
            self.assertEqual(cek.jalur_laporan(None, "delta"), os.path.join(ROOT, "docs", "bukti", "roundtrip_delta.md"))
            mutlak = os.path.join(self.dir, "m.md")
            self.assertEqual(cek.jalur_laporan(mutlak, "a"), mutlak)
        finally:
            os.chdir(cwd)

    def test_kode_keluar_cli(self):
        import subprocess
        e = self.ekspor(sampel())
        laporan = os.path.join(self.dir, "cli.md")
        base = [sys.executable, os.path.join(ROOT, "benchmark", "cek_roundtrip.py"), "--sumber", self.sumber,
                "--ekspor", e, "--nama", "cli", "--laporan", laporan, "--jumlah-diharapkan", "3",
                "--multiline-diharapkan", "1"]
        self.assertEqual(subprocess.run(base, capture_output=True).returncode, 0)
        b = sampel()
        b[0]["notes"] = "ubah"
        e2 = self.ekspor(b, "rusak.csv")
        base[base.index(e)] = e2
        self.assertEqual(subprocess.run(base, capture_output=True).returncode, 1)
        base[base.index(e2)] = os.path.join(self.dir, "tidak_ada")
        self.assertEqual(subprocess.run(base, capture_output=True).returncode, 1)


@unittest.skipUnless(os.path.exists(SUMBER_ASLI), "CSV sumber tidak ada")
class PadaCsvAsli(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        cls.dir = cls._tmp.name
        with open(SUMBER_ASLI, encoding="utf-8", newline="") as f:
            baris = list(csv.reader(f))
        cls.header, cls.isi = baris[0], baris[1:]

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    def tulis(self, nama, header, isi):
        jalur = os.path.join(self.dir, nama)
        with open(jalur, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(header)
            w.writerows(isi)
        return jalur

    def jalankan(self, ekspor):
        with contextlib.redirect_stdout(io.StringIO()):
            return cek.jalankan_cek(SUMBER_ASLI, ekspor, "asli")

    def test_salinan_identik_lulus_dan_hash_sama_dengan_acuan(self):
        e = self.tulis("identik.csv", self.header, self.isi)
        self.assertEqual(self.jalankan(e), 0)
        _, baris, _ = cek.baca_csv(SUMBER_ASLI)
        self.assertEqual(len(baris), 11033)
        with open(ACUAN_HASH, encoding="utf-8", newline="") as f:
            r = csv.reader(f)
            next(r)
            acuan = {a: b for a, b in r}
        hitung = {x["event_id"]: cek.hitung_hash_record(x) for x in baris}
        self.assertEqual(hitung, acuan)

    def test_satu_sel_diubah_gagal(self):
        isi = [list(r) for r in self.isi]
        isi[100][self.header.index("notes")] = "diubah"
        self.assertEqual(self.jalankan(self.tulis("sel.csv", self.header, isi)), 1)

    def test_satu_baris_dihapus_gagal(self):
        self.assertEqual(self.jalankan(self.tulis("hapus.csv", self.header, self.isi[:-1])), 1)

    def test_kolom_tahun_bocor_gagal(self):
        isi = [r + ["2010"] for r in self.isi]
        self.assertEqual(self.jalankan(self.tulis("tahun.csv", self.header + ["tahun"], isi)), 1)

    def test_kolom_event_time_hilang_gagal(self):
        i = self.header.index("event_time")
        h = self.header[:i] + self.header[i + 1:]
        isi = [r[:i] + r[i + 1:] for r in self.isi]
        self.assertEqual(self.jalankan(self.tulis("hilang.csv", h, isi)), 1)


if __name__ == "__main__":
    unittest.main()
