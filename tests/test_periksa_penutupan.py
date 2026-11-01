"""Uji benchmark/periksa_penutupan.py (pemeriksa penutupan UTS milik Performance Analyst).

Dijalankan dari akar repositori: python -m unittest tests.test_periksa_penutupan
Memakai folder sementara berisi berkas buatan, tanpa Spark, Docker, atau Redis. Dua uji terakhir memakai bukti asli di repositori
dan dilewati kalau berkasnya tidak ada.
"""
import contextlib
import importlib.util
import io
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

spec = importlib.util.spec_from_file_location("periksa_penutupan", ROOT / "benchmark" / "periksa_penutupan.py")
pp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pp)

CSV = "data/raw/Global_Landslide_Catalog_Export_rows.csv"


def laporan(storage, hasil=None, kesimpulan="LULUS", sumber=CSV, judul=None):
    hasil = hasil or ["LULUS"] * 8
    baris = [f"# Laporan round-trip: {judul or storage}", "", f"- Sumber: `{sumber}`", f"- Kesimpulan: **{kesimpulan}**", "",
             "| No | Pemeriksaan | Hasil | Keterangan |", "|---|---|---|---|"]
    baris += [f"| {i} | pemeriksaan {i} | {h} | ket |" for i, h in enumerate(hasil)]
    return "\n".join(baris) + "\n"


UJI_ASAP = """# Uji asap baca: kebenaran jawaban, tanpa catatan waktu
[ LULUS ] Delta: fatality_count terisi dan bisa menjadi angka
[ LULUS ] Lookup event_id 4924
[ LULUS ] Top 10 korban jiwa
KESIMPULAN uji asap: LULUS
"""

MUAT_RAW = "from common.baca_csv import baca_csv_mentah, tambah_tahun\ndf = tambah_tahun(baca_csv_mentah(spark, RAW_CSV))\n"
BACA_CSV = 'OPSI_BACA = {"header": "true", "multiLine": "true"}\n'


class Pohon:
    """Folder sementara yang meniru susunan repositori. Awalnya lengkap dan lulus."""

    def __init__(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.tulis("results/.gitkeep", "")
        for s in pp.STORAGE:
            self.tulis(f"docs/bukti/roundtrip_{s}.md", laporan(s))
        self.tulis("docs/bukti/uji_asap.log", UJI_ASAP)
        self.tulis("delta/muat_raw.py", MUAT_RAW)
        self.tulis("parquet/muat_raw.py", MUAT_RAW)
        self.tulis("common/baca_csv.py", BACA_CSV)

    def tulis(self, rel, isi):
        jalur = Path(self.root) / rel
        jalur.parent.mkdir(parents=True, exist_ok=True)
        jalur.write_text(isi, encoding="utf-8")

    def hapus(self, rel):
        (Path(self.root) / rel).unlink()

    def bersihkan(self):
        self.tmp.cleanup()


class DasarUji(unittest.TestCase):
    def setUp(self):
        self.p = Pohon()
        self.addCleanup(self.p.bersihkan)

    def kode(self):
        with contextlib.redirect_stdout(io.StringIO()):
            return pp.main(self.p.root)


class UjiDasar(DasarUji):
    def test_pohon_lengkap_lulus(self):
        self.assertEqual(self.kode(), 0)


class UjiResults(DasarUji):
    def test_berkas_angka_gagal(self):
        self.p.tulis("results/latensi.csv", "p50,12\n")
        ok, ket = pp.periksa_results(self.p.root)
        self.assertFalse(ok)
        self.assertIn("latensi.csv", ket)
        self.assertEqual(self.kode(), 1)

    def test_berkas_di_subfolder_gagal(self):
        self.p.tulis("results/x/a.json", "{}")
        self.assertFalse(pp.periksa_results(self.p.root)[0])

    def test_readme_diizinkan(self):
        self.p.tulis("results/README.md", "catatan")
        self.assertTrue(pp.periksa_results(self.p.root)[0])


class UjiLaporan(DasarUji):
    def test_kesimpulan_gagal(self):
        self.p.tulis("docs/bukti/roundtrip_delta.md", laporan("delta", kesimpulan="GAGAL"))
        self.assertFalse(pp.periksa_laporan("delta", self.p.root)[0])
        self.assertEqual(self.kode(), 1)

    def test_laporan_hilang(self):
        self.p.hapus("docs/bukti/roundtrip_redis.md")
        ok, ket = pp.periksa_laporan("redis", self.p.root)
        self.assertFalse(ok)
        self.assertIn("tidak ada", ket)

    def test_tanpa_baris_kesimpulan(self):
        self.p.tulis("docs/bukti/roundtrip_parquet.md", "# Laporan round-trip: parquet\n")
        self.assertFalse(pp.periksa_laporan("parquet", self.p.root)[0])

    def test_kesimpulan_lulus_tetapi_tabel_berisi_gagal_ditolak(self):
        hasil = ["LULUS"] * 8
        hasil[5] = "GAGAL"
        self.p.tulis("docs/bukti/roundtrip_delta.md", laporan("delta", hasil=hasil))
        ok, ket = pp.periksa_laporan("delta", self.p.root)
        self.assertFalse(ok)
        self.assertIn("5", ket)

    def test_pemeriksaan_kurang_ditolak(self):
        self.p.tulis("docs/bukti/roundtrip_delta.md", laporan("delta", hasil=["LULUS"] * 7))
        ok, ket = pp.periksa_laporan("delta", self.p.root)
        self.assertFalse(ok)
        self.assertIn("7", ket)

    def test_pemeriksaan_ganda_ditolak(self):
        teks = laporan("delta") + "| 3 | pemeriksaan 3 lagi | LULUS | ket |\n"
        self.p.tulis("docs/bukti/roundtrip_delta.md", teks)
        self.assertFalse(pp.periksa_laporan("delta", self.p.root)[0])

    def test_laporan_storage_lain_ditolak(self):
        self.p.tulis("docs/bukti/roundtrip_delta.md", laporan("delta", judul="parquet"))
        ok, ket = pp.periksa_laporan("delta", self.p.root)
        self.assertFalse(ok)
        self.assertIn("parquet", ket)

    def test_sumber_bukan_csv_asli_ditolak(self):
        self.p.tulis("docs/bukti/roundtrip_delta.md", laporan("delta", sumber="data/lain.csv"))
        self.assertFalse(pp.periksa_laporan("delta", self.p.root)[0])


class UjiUjiAsap(DasarUji):
    def test_kesimpulan_gagal(self):
        self.p.tulis("docs/bukti/uji_asap.log", UJI_ASAP.replace("uji asap: LULUS", "uji asap: GAGAL"))
        self.assertFalse(pp.periksa_uji_asap(self.p.root)[0])

    def test_kesimpulan_lulus_tetapi_ada_baris_gagal(self):
        self.p.tulis("docs/bukti/uji_asap.log", UJI_ASAP + "[ GAGAL ] Lookup event_id 1\n")
        ok, ket = pp.periksa_uji_asap(self.p.root)
        self.assertFalse(ok)
        self.assertIn("GAGAL", ket)

    def test_tanpa_hasil_top_10(self):
        self.p.tulis("docs/bukti/uji_asap.log", UJI_ASAP.replace("[ LULUS ] Top 10 korban jiwa\n", ""))
        self.assertFalse(pp.periksa_uji_asap(self.p.root)[0])

    def test_tanpa_hasil_lookup(self):
        self.p.tulis("docs/bukti/uji_asap.log", UJI_ASAP.replace("[ LULUS ] Lookup event_id 4924\n", ""))
        self.assertFalse(pp.periksa_uji_asap(self.p.root)[0])

    def test_log_hilang(self):
        self.p.hapus("docs/bukti/uji_asap.log")
        self.assertFalse(pp.periksa_uji_asap(self.p.root)[0])

    def test_komentar_di_awal_log_tidak_mengganggu(self):
        self.p.tulis("docs/bukti/uji_asap.log", "# keterangan tambahan\n" + UJI_ASAP)
        self.assertTrue(pp.periksa_uji_asap(self.p.root)[0])


class UjiOpsiBaca(DasarUji):
    def test_parquet_membaca_csv_langsung_ditolak(self):
        self.p.tulis("parquet/muat_raw.py", MUAT_RAW + 'df2 = spark.read.format("csv").load(x)\n')
        ok, ket = pp.periksa_opsi_baca(self.p.root)
        self.assertFalse(ok)
        self.assertIn("parquet/muat_raw.py", ket)

    def test_delta_tanpa_baca_csv_mentah_ditolak(self):
        self.p.tulis("delta/muat_raw.py", "df = spark.read.csv(RAW_CSV)\n")
        ok, ket = pp.periksa_opsi_baca(self.p.root)
        self.assertFalse(ok)
        self.assertIn("delta/muat_raw.py", ket)

    def test_multiline_bukan_true_ditolak(self):
        self.p.tulis("common/baca_csv.py", 'OPSI_BACA = {"multiLine": "false"}\n')
        self.assertFalse(pp.periksa_opsi_baca(self.p.root)[0])

    def test_berkas_hilang(self):
        self.p.hapus("parquet/muat_raw.py")
        self.assertFalse(pp.periksa_opsi_baca(self.p.root)[0])


ADA_GIT = shutil.which("git") is not None


def git(root, *argumen, tanggal=None):
    lingkungan = dict(os.environ)
    if tanggal:
        lingkungan["GIT_AUTHOR_DATE"] = lingkungan["GIT_COMMITTER_DATE"] = tanggal
    subprocess.run(["git", "-C", root, "-c", "user.name=uji", "-c", "user.email=uji@example.com", "-c", "core.autocrlf=false", *argumen],
                   check=True, capture_output=True, env=lingkungan)


KODE_DELTA = pp.KODE_PENENTU["delta"]


@unittest.skipUnless(ADA_GIT, "git tidak ada")
class UjiKesegaran(DasarUji):
    """Waktu berkas memakai waktu komit. Tanggal komit diatur supaya urutannya pasti."""

    def setUp(self):
        super().setUp()
        for s in pp.STORAGE:
            for rel in pp.KODE_PENENTU[s]:
                if not (Path(self.p.root) / rel).exists():
                    self.p.tulis(rel, "# kode\n")
        for rel in pp.KODE_UJI_ASAP:
            if not (Path(self.p.root) / rel).exists():
                self.p.tulis(rel, "# kode\n")
        git(self.p.root, "init", "-q")
        git(self.p.root, "add", "-A")
        git(self.p.root, "commit", "-q", "-m", "awal", tanggal="2026-11-01T10:00:00+0000")

    def komit_ulang(self, rel, tanggal, isi=None):
        self.p.tulis(rel, isi if isi is not None else "# berubah " + tanggal + "\n")
        git(self.p.root, "add", "-A")
        git(self.p.root, "commit", "-q", "-m", "ubah " + rel, tanggal=tanggal)

    def status(self):
        return pp.periksa_kesegaran("docs/bukti/roundtrip_delta.md", KODE_DELTA, self.p.root)

    def test_bukti_dan_kode_satu_komit_segar(self):
        self.assertEqual(self.status()[0], "segar")

    def test_bukti_dikomit_sesudah_kode_segar(self):
        self.komit_ulang("docs/bukti/roundtrip_delta.md", "2026-11-01T12:00:00+0000", isi=laporan("delta") + "\n")
        self.assertEqual(self.status()[0], "segar")

    def test_kode_dikomit_sesudah_bukti_basi_dan_menyebut_berkas(self):
        self.komit_ulang("delta/muat_raw.py", "2026-11-01T12:00:00+0000")
        status, ket = self.status()
        self.assertEqual(status, "basi")
        self.assertIn("delta/muat_raw.py", ket)
        self.assertIn("2026-11-01 12:00 UTC", ket)

    def test_kode_umum_berubah_membuat_bukti_basi(self):
        self.komit_ulang("common/baca_csv.py", "2026-11-01T12:00:00+0000", isi=BACA_CSV + "# ubah\n")
        self.assertEqual(self.status()[0], "basi")

    def test_kode_storage_lain_tidak_memengaruhi(self):
        self.komit_ulang("redis/loader.py", "2026-11-01T12:00:00+0000")
        self.assertEqual(self.status()[0], "segar")

    def test_kode_diubah_belum_dikomit_basi(self):
        self.p.tulis("delta/baca_keluar.py", "# diubah tanpa komit\n")
        self.assertEqual(self.status()[0], "basi")

    def test_bukan_repositori_git_tidak_diketahui(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "docs" / "bukti").mkdir(parents=True)
            (Path(tmp) / "docs" / "bukti" / "roundtrip_delta.md").write_text("x", encoding="utf-8")
            self.assertEqual(pp.periksa_kesegaran("docs/bukti/roundtrip_delta.md", KODE_DELTA, tmp)[0], "tidak diketahui")

    def test_berkas_bukti_hilang_tidak_diketahui(self):
        self.p.hapus("docs/bukti/roundtrip_delta.md")
        self.assertEqual(self.status()[0], "tidak diketahui")

    def test_basi_hanya_peringatan_kecuali_ketat(self):
        self.komit_ulang("delta/muat_raw.py", "2026-11-01T12:00:00+0000", isi=MUAT_RAW + "# ubah\n")
        with contextlib.redirect_stdout(io.StringIO()) as keluar:
            kode_biasa = pp.main(self.p.root)
        self.assertEqual(kode_biasa, 0)
        self.assertIn("PERINGATAN", keluar.getvalue())
        with contextlib.redirect_stdout(io.StringIO()) as keluar_ketat:
            self.assertEqual(pp.main(self.p.root, ketat=True), 1)
        self.assertNotIn("PERINGATAN", keluar_ketat.getvalue())

    def test_tidak_diketahui_gagal_bila_ketat(self):
        # Pohon dasar bukan repositori git
        pohon = Pohon()
        self.addCleanup(pohon.bersihkan)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(pp.main(pohon.root), 0)
            self.assertEqual(pp.main(pohon.root, ketat=True), 1)


class UjiJalankanUlang(DasarUji):
    """Perintah docker diganti tiruan. Yang diuji: perintah yang disusun, penilaian hasil, dan pembersihan folder."""

    def tiruan(self, gagal_pada=None, hasil_laporan=None):
        self.panggilan = []

        def palsu(perintah, root):
            self.panggilan.append(perintah)
            if gagal_pada and any(gagal_pada in bagian for bagian in perintah):
                return 1, "galat tiruan"
            if "benchmark/cek_roundtrip.py" in perintah:
                lap = perintah[perintah.index("--laporan") + 1]
                nama = perintah[perintah.index("--nama") + 1]
                jalur = Path(root) / lap
                jalur.parent.mkdir(parents=True, exist_ok=True)
                jalur.write_text(laporan(nama, hasil=hasil_laporan), encoding="utf-8")
            return 0, ""
        return palsu

    def folder(self):
        return Path(self.p.root) / "exports" / pp.NAMA_SEMENTARA

    def hasil_per_nama(self, **kunci):
        return {n: ok for n, ok, _ in pp.jalankan_ulang(self.p.root, jalankan=self.tiruan(**kunci))}

    def test_semua_berhasil_dan_folder_dihapus(self):
        hasil = pp.jalankan_ulang(self.p.root, jalankan=self.tiruan())
        self.assertEqual(len(hasil), 3 * 2 + 1)
        self.assertTrue(all(ok for _, ok, _ in hasil), hasil)
        self.assertFalse(self.folder().exists())

    def test_semua_perintah_ke_folder_sementara_bukan_exports_atau_bukti(self):
        pp.jalankan_ulang(self.p.root, jalankan=self.tiruan())
        for perintah in self.panggilan:
            self.assertIn(f"EXPORT_DIR=/app/exports/{pp.NAMA_SEMENTARA}", perintah)
            if "--laporan" in perintah:
                self.assertTrue(perintah[perintah.index("--laporan") + 1].startswith(f"exports/{pp.NAMA_SEMENTARA}/"))
        self.assertNotIn("docs/bukti", " ".join(" ".join(p) for p in self.panggilan))

    def test_ekspor_gagal_ditandai_dan_folder_tetap_dihapus(self):
        hasil = self.hasil_per_nama(gagal_pada="redis/ekspor.py")
        self.assertFalse(hasil["Ekspor redis dijalankan ulang"])
        self.assertTrue(hasil["Round-trip delta dijalankan ulang"])
        self.assertFalse(self.folder().exists())

    def test_laporan_berisi_gagal_ditolak(self):
        hasil_lap = ["LULUS"] * 8
        hasil_lap[3] = "GAGAL"
        self.assertFalse(self.hasil_per_nama(hasil_laporan=hasil_lap)["Round-trip delta dijalankan ulang"])

    def test_hash_acuan_gagal(self):
        self.assertFalse(self.hasil_per_nama(gagal_pada="hash_acuan.py")["Hash acuan parquet dijalankan ulang"])

    def test_uji_asap_gagal(self):
        self.assertFalse(self.hasil_per_nama(gagal_pada="uji_asap.py")["Uji asap dijalankan ulang"])

    def test_docker_tidak_ada_semua_gagal(self):
        hasil = pp.jalankan_ulang(self.p.root, jalankan=lambda perintah, root: (127, "perintah tidak ditemukan: docker"))
        self.assertTrue(hasil and not any(ok for _, ok, _ in hasil))
        self.assertFalse(self.folder().exists())

    def test_folder_lama_tidak_dihapus(self):
        self.folder().mkdir(parents=True)
        (self.folder() / "milik_orang.txt").write_text("jangan hapus", encoding="utf-8")
        hasil = pp.jalankan_ulang(self.p.root, jalankan=self.tiruan())
        self.assertEqual(len(hasil), 1)
        self.assertFalse(hasil[0][1])
        self.assertTrue((self.folder() / "milik_orang.txt").exists())
        self.assertEqual(self.panggilan, [])


@unittest.skipUnless((ROOT / "docs" / "bukti" / "roundtrip_delta.md").exists(), "bukti asli tidak ada")
class UjiPadaRepositoriAsli(unittest.TestCase):
    def test_bukti_dan_kode_asli_lulus(self):
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(pp.main(str(ROOT)), 0)

    def test_pemeriksa_tidak_menulis_apa_pun(self):
        sebelum = sorted(str(p) for p in ROOT.joinpath("results").rglob("*"))
        with contextlib.redirect_stdout(io.StringIO()):
            pp.main(str(ROOT))
        self.assertEqual(sebelum, sorted(str(p) for p in ROOT.joinpath("results").rglob("*")))


if __name__ == "__main__":
    unittest.main()
