"""Uji benchmark/catat.py dan benchmark/umum.py. Tanpa Spark, tanpa Docker, tanpa menulis ke results/ proyek."""
import csv
import os
import re
import sys
import tempfile
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from benchmark import catat  # noqa: E402
from benchmark import umum  # noqa: E402


def baris_q4(**ubah):
    b = {"skenario": "s1", "storage": "delta", "versi": "v0", "cache": "hangat", "ulangan": 1, "ms": 812.4, "baris_hasil": 112}
    b.update(ubah)
    return b


class DasarUji(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name

    def tearDown(self):
        self._tmp.cleanup()

    def baca(self, nama):
        with open(os.path.join(self.dir, nama), encoding="utf-8", newline="") as f:
            return list(csv.reader(f))


class UjiCatat(DasarUji):
    def test_berkas_baru_menulis_header_dan_baris(self):
        catat.tambah_baris("q4.csv", baris_q4(), self.dir)
        isi = self.baca("q4.csv")
        self.assertEqual(isi[0], catat.SKEMA["q4.csv"])
        self.assertEqual(len(isi), 2)
        self.assertEqual(isi[1][catat.SKEMA["q4.csv"].index("ms")], "812.400")

    def test_header_ditulis_sekali(self):
        catat.tambah_baris("q4.csv", baris_q4(), self.dir)
        catat.tambah_baris("q4.csv", baris_q4(ulangan=2), self.dir)
        self.assertEqual(len(self.baca("q4.csv")), 3)

    def test_waktu_utc_otomatis_dan_formatnya(self):
        catat.tambah_baris("q4.csv", baris_q4(), self.dir)
        waktu = self.baca("q4.csv")[1][0]
        self.assertRegex(waktu, r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")

    def test_kolom_asing_ditolak(self):
        with self.assertRaises(ValueError) as k:
            catat.tambah_baris("q4.csv", baris_q4(tambahan=1), self.dir)
        self.assertIn("tambahan", str(k.exception))
        self.assertFalse(os.path.exists(os.path.join(self.dir, "q4.csv")))

    def test_kolom_hilang_ditolak(self):
        b = baris_q4()
        del b["ms"]
        with self.assertRaises(ValueError) as k:
            catat.tambah_baris("q4.csv", b, self.dir)
        self.assertIn("ms", str(k.exception))

    def test_nama_di_luar_bagian_2_4_ditolak(self):
        for nama in ("hasil_sendiri.csv", "../luar.csv", "docker_stats/../x.txt", "analitik/a1.csv"):
            with self.subTest(nama=nama), self.assertRaises(ValueError):
                catat.tambah_baris(nama, baris_q4(), self.dir)

    def test_header_lama_berbeda_ditolak(self):
        with open(os.path.join(self.dir, "q4.csv"), "w", encoding="utf-8") as f:
            f.write("kolom_lain,x\n1,2\n")
        with self.assertRaises(ValueError):
            catat.tambah_baris("q4.csv", baris_q4(), self.dir)

    def test_nan_dan_tak_hingga_ditolak(self):
        for nilai in (float("nan"), float("inf")):
            with self.subTest(nilai=nilai), self.assertRaises(ValueError):
                catat.tambah_baris("q4.csv", baris_q4(ms=nilai), self.dir)

    def test_none_menjadi_sel_kosong_dan_boolean_huruf_kecil(self):
        b = {"skenario": "s2", "storage": "delta", "versi_dibaca": "v2", "cache": "hangat", "ulangan": 1, "ms": 5.0,
             "selisih_korban": 10, "baris_berubah": 7, "persiapan_detik": None, "persiapan_byte": None}
        catat.tambah_baris("q6.csv", b, self.dir)
        baris = self.baca("q6.csv")[1]
        self.assertEqual(baris[-2:], ["", ""])
        self.assertEqual(catat._format(True), "true")

    def test_docker_stats_per_sesi(self):
        b = {"sesi": "Q13_s4", "container": "glc-uts-redis-1", "cpu_persen": 1.5, "mem_byte": 1000, "mem_batas_byte": 4000}
        catat.tambah_baris("docker_stats/Q13_s4_20261126.csv", b, self.dir)
        self.assertEqual(self.baca("docker_stats/Q13_s4_20261126.csv")[0], catat.SKEMA_DOCKER_STATS)

    def test_catatan_boleh_mengandung_koma_dan_baris_baru(self):
        b = {"skenario": "s1", "storage": "parquet", "versi_sumber": "csv", "ulangan": 1, "baris": 11033, "detik": 12.5,
             "baris_per_detik": 882.64, "catatan": "ada unduhan, jar\nbaru"}
        catat.tambah_baris("load.csv", b, self.dir)
        self.assertEqual(catat.baca_baris("load.csv", self.dir)[0]["catatan"], "ada unduhan, jar\nbaru")

    def test_tulis_ulang_deterministik_dan_tidak_merusak_bila_salah(self):
        baris = [{"skenario": "s1", "storage": "delta", "query": "Q4", "versi": "v0", "cache": "hangat", "n": 10,
                  "p50_ms": 1.0, "p95_ms": 2.0}]
        catat.tulis_ulang("ringkasan.csv", baris, self.dir)
        def isi():
            with open(os.path.join(self.dir, "ringkasan.csv"), "rb") as f:
                return f.read()

        pertama = isi()
        catat.tulis_ulang("ringkasan.csv", baris, self.dir)
        self.assertEqual(pertama, isi())
        with self.assertRaises(ValueError):
            catat.tulis_ulang("ringkasan.csv", baris + [{"salah": 1}], self.dir)
        self.assertEqual(pertama, isi())

    def test_baca_baris_berkas_hilang(self):
        with self.assertRaises(FileNotFoundError):
            catat.baca_baris("q4.csv", self.dir)

    def test_env_results_dir_dipakai(self):
        lama = os.environ.get("RESULTS_DIR")
        os.environ["RESULTS_DIR"] = self.dir
        try:
            self.assertEqual(catat.direktori_results(), os.path.abspath(self.dir))
        finally:
            if lama is None:
                del os.environ["RESULTS_DIR"]
            else:
                os.environ["RESULTS_DIR"] = lama

    def test_semua_kolom_skema_sesuai_bagian_2_4(self):
        self.assertEqual(catat.SKEMA["load.csv"][:3], ["waktu_utc", "skenario", "storage"])
        self.assertEqual(len(catat.SKEMA["q5.csv"]), 10)
        self.assertEqual(len(catat.SKEMA["ukuran.csv"]), 11)


class UjiUmum(unittest.TestCase):
    def test_persentil_sepuluh_ulangan(self):
        data = [10, 9, 8, 7, 6, 5, 4, 3, 2, 1]
        self.assertEqual(umum.persentil(data, 50), 5)    # nilai ke-5
        self.assertEqual(umum.persentil(data, 95), 10)   # nilai ke-10 (terbesar)

    def test_persentil_n_kecil(self):
        self.assertEqual(umum.persentil([7], 50), 7)
        self.assertEqual(umum.persentil([7], 95), 7)
        self.assertEqual(umum.persentil([1, 2, 3], 50), 2)   # ceil(1,5) = 2
        self.assertEqual(umum.persentil([1, 2, 3], 95), 3)

    def test_persentil_tidak_mengubah_masukan_dan_menolak_kosong(self):
        data = [3, 1, 2]
        umum.persentil(data, 50)
        self.assertEqual(data, [3, 1, 2])
        with self.assertRaises(ValueError):
            umum.persentil([], 50)
        with self.assertRaises(ValueError):
            umum.persentil([1], 0)

    def test_jalur_log_aman(self):
        self.assertTrue(umum.jalur_log_aman("docs/bukti/uas/T3c_s1.log"))
        self.assertFalse(umum.jalur_log_aman("results/log.txt"))
        self.assertFalse(umum.jalur_log_aman("results/analitik/x.log"))

    def test_pelapor_lulus_gagal_dan_dilewati(self):
        lap = umum.Pelapor()
        self.assertFalse(lap.semua_lulus())  # tanpa pemeriksaan tidak boleh dianggap lulus
        lap.periksa("a", True)
        lap.dilewati("b", "alasan")
        self.assertTrue(lap.semua_lulus())
        lap.periksa("c", False, "rusak")
        self.assertFalse(lap.semua_lulus())

    def test_pelapor_menolak_menyimpan_ke_results(self):
        with self.assertRaises(ValueError):
            umum.Pelapor().simpan("results/log.txt")

    def test_pelapor_simpan_dengan_kepala(self):
        with tempfile.TemporaryDirectory() as tmp:
            lap = umum.Pelapor()
            lap.periksa("a", True)
            jalur = os.path.join(tmp, "sub", "x.log")
            lap.simpan(jalur, umum.kepala_log("Judul", "python x.py"))
            with open(jalur, encoding="utf-8") as f:
                isi = f.read()
        self.assertTrue(isi.startswith("# Judul"))
        self.assertIn("# Peran   : Performance Analyst", isi)
        self.assertIn("[ LULUS ] a", isi)

    def test_ambil_melaporkan_kartu_yang_belum_digabung(self):
        with self.assertRaises(umum.KonfigurasiBelumSiap) as k:
            umum.ambil("common.kolom", "KOLOM_BERSIH_TIDAK_ADA")
        self.assertIn("T0", str(k.exception))
        self.assertEqual(umum.ambil("common.kolom", "JUMLAH_KOLOM"), 31)


if __name__ == "__main__":
    unittest.main()
