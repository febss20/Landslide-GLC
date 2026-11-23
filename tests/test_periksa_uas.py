"""Uji unit lengkap untuk benchmark/periksa_uas.py (Kartu V: C01..C99 dan DOC01..DOC06)."""
import csv
import hashlib
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from benchmark import periksa_uas
from common import kolom

ROOT = Path(__file__).resolve().parents[1]


def _sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


class TestPeriksaUasInti(unittest.TestCase):
    def test_semua_kode_cek_terdaftar(self):
        # Pastikan setiap kode C01..C99 dan DOC01..DOC06 ada di SEMUA_CEK_SAH.
        diharapkan = {
            "C01", "C02", "C03",
            "C10", "C11", "C12", "C13",
            "C20", "C21", "C22", "C23", "C24",
            "C30", "C31", "C32", "C33", "C34", "C35", "C36", "C37",
            "C40", "C41", "C42", "C43", "C44", "C45", "C46", "C47",
            "C50", "C51", "C52", "C53", "C54", "C55", "C56", "C57", "C58", "C59",
            "C60", "C61", "C62",
            "C70", "C71", "C72", "C73", "C74", "C75", "C76",
            "C80", "C81", "C82",
            "C90", "C91", "C98", "C99",
            "DOC01", "DOC02", "DOC03", "DOC04", "DOC05", "DOC06",
        }
        self.assertEqual(set(periksa_uas.SEMUA_CEK_SAH), diharapkan)

    def test_c01_lulus_dan_uji_gagal_tukar_kolom(self):
        self.assertTrue(all(ok for _, ok, _ in periksa_uas.periksa_c01(ROOT)))
        tukar = list(kolom.KOLOM_BERSIH)
        tukar[0], tukar[1] = tukar[1], tukar[0]
        with patch.object(kolom, "KOLOM_BERSIH", tukar):
            self.assertFalse(all(ok for _, ok, _ in periksa_uas.periksa_c01(ROOT)))

    def test_c03_lulus_dan_gagal_mesin_hilang(self):
        self.assertTrue(all(ok for _, ok, _ in periksa_uas.periksa_c03(ROOT)))
        with tempfile.TemporaryDirectory() as td:
            self.assertFalse(all(ok for _, ok, _ in periksa_uas.periksa_c03(Path(td))))

    def test_c44_uji_gagal_479_baris_hangat_dan_exit_1(self):
        sumber = ROOT / "results" / "q1_q3.csv"
        if not sumber.is_file():
            self.skipTest("results/q1_q3.csv belum tersedia")
        with tempfile.TemporaryDirectory() as td:
            root_tmp = Path(td)
            (root_tmp / "results").mkdir()
            with sumber.open(encoding="utf-8", newline="") as f:
                rows = list(csv.DictReader(f))
            # Hapus tepat satu baris hangat -> 479 baris hangat.
            dihapus = False
            sisa = []
            for r in rows:
                if not dihapus and r["cache"] == "hangat":
                    dihapus = True
                    continue
                sisa.append(r)
            with (root_tmp / "results" / "q1_q3.csv").open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0].keys()), lineterminator="\n")
                w.writeheader()
                w.writerows(sisa)
            kode = periksa_uas.main(["--cek", "C44", "--root", str(root_tmp)])
            self.assertEqual(kode, 1)

    def test_folder_results_kosong_semua_cek_inti_gagal(self):
        # Uji gagal kartu V: folder results/ kosong harus membuat semua cek berkas inti GAGAL, bukan LULUS.
        with tempfile.TemporaryDirectory() as td:
            root_tmp = Path(td)
            (root_tmp / "results").mkdir()
            for kode in ("C40", "C41", "C42", "C44", "C45", "C46", "C47", "C50", "C53", "C54", "C55", "C56", "C57", "C58", "C59", "C90", "C91"):
                res = periksa_uas.jalankan_cek(kode, root_tmp)
                self.assertTrue(any(st == "GAGAL" for _, st, _ in res), f"{kode} tidak GAGAL pada results/ kosong: {res}")

    def test_c80_c82_cadangan_tidak_dikerjakan_lulus_dan_korup_gagal(self):
        with tempfile.TemporaryDirectory() as td:
            root_tmp = Path(td)
            (root_tmp / "results").mkdir()
            for kode in ("C80", "C81", "C82"):
                res = periksa_uas.jalankan_cek(kode, root_tmp)
                self.assertEqual(res[0][1], "LULUS")
                self.assertIn("tidak dikerjakan", res[0][2])
            # Tulis konkurensi.csv rusak (durasi 0) -> C82 harus GAGAL.
            (root_tmp / "results" / "konkurensi.csv").write_text(
                "waktu_utc,skenario,storage,query,klien,durasi_detik,jumlah_query,qps,p50_ms,p95_ms\n"
                "2026-11-21T00:00:00Z,s1,redis,Q1,4,0,10,0,1,1\n",
                encoding="utf-8",
            )
            self.assertEqual(periksa_uas.jalankan_cek("C82", root_tmp)[0][1], "GAGAL")

    def test_c98_berkas_asing_gagal(self):
        with tempfile.TemporaryDirectory() as td:
            root_tmp = Path(td)
            (root_tmp / "results").mkdir()
            (root_tmp / "results" / "load.csv").write_text("x\n", encoding="utf-8")
            self.assertTrue(periksa_uas.periksa_c98(root_tmp)[0][1])
            (root_tmp / "results" / "catatan_asing.txt").write_text("asing\n", encoding="utf-8")
            self.assertFalse(periksa_uas.periksa_c98(root_tmp)[0][1])

    def test_c71_dan_c24_lulus_dan_uji_gagal(self):
        self.assertTrue(all(ok for _, ok, _ in periksa_uas.periksa_c71(ROOT)))
        self.assertTrue(all(ok for _, ok, _ in periksa_uas.periksa_c24(ROOT)))
        with tempfile.TemporaryDirectory() as td:
            root_tmp = Path(td)
            (root_tmp / "dashboard").mkdir()
            (root_tmp / "dashboard" / "data.py").write_text('def f(r):\n    r.set("x", 1)\n', encoding="utf-8")
            self.assertFalse(all(ok for _, ok, _ in periksa_uas.periksa_c71(root_tmp)))

    def test_c99_basi_peringatan_biasa_dan_gagal_pada_ketat(self):
        with tempfile.TemporaryDirectory() as td:
            root_tmp = Path(td)
            # Buat seluruh file log dan kode pada peta kesegaran; satu kode dibuat lebih baru dari log-nya.
            for log_rel, kode_list in periksa_uas.PETA_KESEGARAN_UAS:
                p_log = root_tmp / log_rel
                p_log.parent.mkdir(parents=True, exist_ok=True)
                p_log.write_text("ok\n", encoding="utf-8")
                os.utime(p_log, (1700000100, 1700000100))
                for k_rel in kode_list:
                    p_k = root_tmp / k_rel
                    p_k.parent.mkdir(parents=True, exist_ok=True)
                    p_k.write_text("# kode\n", encoding="utf-8")
                    os.utime(p_k, (1700000000, 1700000000))
            self.assertTrue(periksa_uas.periksa_c99(root_tmp, ketat=True)[0][1])

            # Ubah mtime satu kode lebih baru dari log -> biasa tetap True (peringatan), ketat False (GAGAL).
            p_kode_ubah = root_tmp / "benchmark" / "ringkas.py"
            os.utime(p_kode_ubah, (1700000500, 1700000500))
            self.assertTrue(periksa_uas.periksa_c99(root_tmp, ketat=False)[0][1])
            self.assertFalse(periksa_uas.periksa_c99(root_tmp, ketat=True)[0][1])

    def test_tolak_log_di_results(self):
        with self.assertRaises(SystemExit) as ctx:
            periksa_uas.main(["--cek", "C01", "--log", "results/salah.log"])
        self.assertEqual(ctx.exception.code, 2)


class TestPeriksaUasDocD33(unittest.TestCase):
    def _buat_repo_doc_lengkap(self, root_tmp: Path) -> None:
        (root_tmp / "docs" / "bukti" / "uas" / "pemrosesan").mkdir(parents=True)
        (root_tmp / "results").mkdir(parents=True)

        (root_tmp / "docs" / "keputusan.md").write_text("D30 U1 U15\nD33 disahkan\n", encoding="utf-8")
        (root_tmp / "docs" / "rencana-implementasi-uas.md").write_text("Target 30 November 2026\n", encoding="utf-8")
        (root_tmp / "docs" / "rencana-penyesuaian-uas-19-11-2026.md").write_text(
            "30 November X01 X02 X03 X04 X05\n", encoding="utf-8"
        )
        (root_tmp / "docs" / "bukti" / "uas" / "pemrosesan_spark.log").write_text(
            "# P02 hasil_action kelompok=112\n# P02 stage maks_bersamaan=2\nKESIMPULAN Q4: LULUS\n",
            encoding="utf-8",
        )
        (root_tmp / "docs" / "bukti" / "uas" / "pemrosesan" / "q4_explain.txt").write_text("plan\n", encoding="utf-8")
        (root_tmp / "docs" / "bukti" / "uas" / "pemrosesan" / "q4_jobs.json").write_text("[]\n", encoding="utf-8")
        (root_tmp / "docs" / "bukti" / "uas" / "pemrosesan" / "q4_stages.json").write_text("[]\n", encoding="utf-8")
        (root_tmp / "docs" / "bukti" / "uas" / "D2_D5_dashboard.log").write_text(
            "test_doc04_label_versi_salah_ditolak_di_semua_halaman_berversi ok\n"
            "test_d1_doc04_hasil_filter_kosong_dan_korban_semua_kosong ok\n"
            "KESIMPULAN D2_D5: LULUS\n",
            encoding="utf-8",
        )

        # analisis-uas.md dengan hash tinjauan yang ditandatangani (tanpa hash diri sendiri — gunakan berkas terpisah atau hash konten).
        isi_an = "\n".join(f"## {k.upper()}. Judul\nSumber dan batas.\n" for k in periksa_uas.KODE_ANALITIK)
        p_an = root_tmp / "docs" / "analisis-uas.md"
        p_an.write_text(isi_an, encoding="utf-8")

        isi_lc = "\n".join([
            "Evaluasi kasus bisnis", "Identifikasi data", "Akuisisi dan penyaringan",
            "Ekstraksi", "Validasi dan pembersihan", "Agregasi dan representasi",
            "Analisis", "Visualisasi", "Pemanfaatan hasil",
            "Database Redis bukan kontrol akses pengguna.",
        ])
        p_lc = root_tmp / "docs" / "lifecycle-uas.md"
        p_lc.write_text(isi_lc + "\n", encoding="utf-8")

        p_res = root_tmp / "results" / "hipotesis.md"
        p_res.write_text("# H1..H5\n", encoding="utf-8")
        (root_tmp / "docs" / "paket-pengumpulan-uas.md").write_text(
            f"| `results/hipotesis.md` | {p_res.stat().st_size} | `{_sha(p_res)}` |\n",
            encoding="utf-8",
        )

    def test_doc01_gagal_tanpa_30_november(self):
        with tempfile.TemporaryDirectory() as td:
            r = Path(td)
            self._buat_repo_doc_lengkap(r)
            (r / "docs" / "rencana-implementasi-uas.md").write_text("Hanya Desember\n", encoding="utf-8")
            self.assertEqual(periksa_uas.periksa_doc01(r)[0][1], "GAGAL")

    def test_doc02_gagal_jika_hanya_explain_tanpa_stages_dan_action(self):
        with tempfile.TemporaryDirectory() as td:
            r = Path(td)
            self._buat_repo_doc_lengkap(r)
            (r / "docs" / "bukti" / "uas" / "pemrosesan" / "q4_stages.json").unlink()
            (r / "docs" / "bukti" / "uas" / "pemrosesan_spark.log").write_text("hanya explain\n", encoding="utf-8")
            self.assertEqual(periksa_uas.periksa_doc02(r)[0][1], "GAGAL")

    def test_doc03_gagal_klaim_s4_kejadian_nyata_dan_hash_tinjauan_basi(self):
        with tempfile.TemporaryDirectory() as td:
            r = Path(td)
            self._buat_repo_doc_lengkap(r)
            p_an = r / "docs" / "analisis-uas.md"
            p_an.write_text(p_an.read_text(encoding="utf-8") + "\nTotal 1.103.300 kejadian nyata.\n", encoding="utf-8")
            self.assertEqual(periksa_uas.periksa_doc03(r)[0][1], "GAGAL")

            # Hash tinjauan lama yang tidak cocok lagi setelah berkas diubah harus GAGAL.
            isi_bersih = "\n".join(f"## {k.upper()}. Judul\n" for k in periksa_uas.KODE_ANALITIK)
            p_an.write_text(isi_bersih + "\nDitinjau Peninjau 2026-11-28 hash " + ("a" * 64) + "\n", encoding="utf-8")
            res = periksa_uas.periksa_doc03(r)
            self.assertEqual(res[1][1], "GAGAL")

    def test_doc04_gagal_tanpa_bukti_apptest_versi_salah(self):
        with tempfile.TemporaryDirectory() as td:
            r = Path(td)
            self._buat_repo_doc_lengkap(r)
            (r / "docs" / "bukti" / "uas" / "D2_D5_dashboard.log").write_text("hanya teks biasa\n", encoding="utf-8")
            self.assertEqual(periksa_uas.periksa_doc04(r)[0][1], "GAGAL")

    def test_doc05_gagal_tanpa_pemanfaatan_atau_klaim_redis_kontrol_akses(self):
        with tempfile.TemporaryDirectory() as td:
            r = Path(td)
            self._buat_repo_doc_lengkap(r)
            p_lc = r / "docs" / "lifecycle-uas.md"
            p_lc.write_text(p_lc.read_text(encoding="utf-8").replace("Pemanfaatan hasil", ""), encoding="utf-8")
            self.assertEqual(periksa_uas.periksa_doc05(r)[0][1], "GAGAL")

            p_lc.write_text(
                "Evaluasi kasus bisnis Identifikasi data Akuisisi dan penyaringan Ekstraksi "
                "Validasi dan pembersihan Agregasi dan representasi Analisis Visualisasi Pemanfaatan hasil "
                "Database Redis adalah kontrol akses pengguna.\n",
                encoding="utf-8",
            )
            self.assertEqual(periksa_uas.periksa_doc05(r)[0][1], "GAGAL")

    def test_doc06_gagal_hash_manifest_berbeda(self):
        with tempfile.TemporaryDirectory() as td:
            r = Path(td)
            self._buat_repo_doc_lengkap(r)
            self.assertEqual(periksa_uas.periksa_doc06(r)[0][1], "LULUS")
            # Ubah isi file yang tercatat di manifest -> DOC06 harus GAGAL.
            (r / "results" / "hipotesis.md").write_text("# Berubah\n", encoding="utf-8")
            self.assertEqual(periksa_uas.periksa_doc06(r)[0][1], "GAGAL")

    def test_ketat_memisahkan_status_implementasi_dan_paket(self):
        # Bagian 8.1: paket DOC lulus tidak boleh membuat --ketat lulus jika satu uji inti gagal.
        with tempfile.TemporaryDirectory() as td:
            r = Path(td)
            self._buat_repo_doc_lengkap(r)
            with patch.object(periksa_uas, "periksa_doc03", return_value=[("DOC03", "LULUS", "ok")]), \
                 patch.object(periksa_uas, "periksa_doc05", return_value=[("DOC05", "LULUS", "ok")]):
                kode = periksa_uas.main(["--ketat", "--root", str(r)])
                self.assertEqual(kode, 1)


if __name__ == "__main__":
    unittest.main()
