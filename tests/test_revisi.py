"""Uji fungsi murni scripts/data/revisi.py (kartu T4a) tanpa Spark."""
from pathlib import Path
import tempfile
import unittest

from scripts.data import revisi


class UjiRevisiT4a(unittest.TestCase):
    def test_pembulatan_baku_seluruh_skenario_k1_sampai_k5(self):
        harapan = {
            "s1": {"r1": 1508, "r2": 90, "r3": 110, "r4": 552, "r5": 1103},
            "s2": {"r1": 15080, "r2": 900, "r3": 1103, "r4": 5517, "r5": 11033},
            "s3": {"r1": 75400, "r2": 4500, "r3": 5517, "r4": 27583, "r5": 55165},
            "s4": {"r1": 150800, "r2": 9000, "r3": 11033, "r4": 55165, "r5": 110330},
        }
        for sk, peta in harapan.items():
            for p, nilai in peta.items():
                self.assertEqual(revisi.target_baris_putaran(sk, p), nilai, f"Salah untuk {sk} {p}")

        # Pastikan S2 R4 tidak jatuh ke 5516 (round Python ke genap).
        self.assertEqual(revisi.hitung_jumlah_target(110330, 5), 5517)

    def test_daftar_putaran_dan_penolakan_terkumpul_r1_r2(self):
        self.assertEqual(revisi.daftar_putaran("semua", "tersebar"), ["r1", "r2", "r3", "r4", "r5"])
        self.assertEqual(revisi.daftar_putaran("semua", "terkumpul"), ["r3", "r4", "r5"])
        self.assertEqual(revisi.daftar_putaran("r4", "terkumpul"), ["r4"])
        for ilegal in ("r1", "r2"):
            with self.assertRaises(ValueError):
                revisi.daftar_putaran(ilegal, "terkumpul")

    def test_kolom_koreksi_hanya_event_id_tahun_dan_kolom_ubah(self):
        self.assertEqual(revisi.kolom_koreksi("r1"), ["event_id", "tahun", "country_code", "country_name"])
        self.assertEqual(revisi.kolom_koreksi("r2"), ["event_id", "tahun", "event_import_source"])
        self.assertEqual(revisi.kolom_koreksi("r3"), ["event_id", "tahun", "latitude", "longitude", "location_accuracy"])
        self.assertEqual(revisi.kolom_koreksi("r4"), ["event_id", "tahun", "fatality_count", "injury_count"])
        self.assertEqual(revisi.kolom_koreksi("r5"), ["event_id", "tahun", "landslide_trigger", "landslide_size"])
        self.assertEqual(revisi.prefix_koreksi("tersebar"), "koreksi")
        self.assertEqual(revisi.prefix_koreksi("terkumpul"), "koreksi_terkumpul")

    def test_validasi_akar_dan_jalur_log(self):
        revisi.validasi_akar("/glc/uas")
        for buruk in ("/glc/raw", "/glc/delta/glc", "/glc/parquet/glc_raw", "/tmp/uas"):
            with self.assertRaises(ValueError):
                revisi.validasi_akar(buruk)
        with self.assertRaises(ValueError):
            revisi.validasi_jalur_log(revisi.config.RESULTS_DIR / "T4a.log")
        revisi.validasi_jalur_log(revisi.ROOT / "docs" / "bukti" / "uas" / "T4a_s1.log")

    def test_periksa_dokumen_hasil_revisi_mendeteksi_kurang(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "hasil-revisi.md"
            p.write_text("# Kosong\n", encoding="utf-8")
            cek = revisi.periksa_dokumen_hasil_revisi(p)
            self.assertFalse(all(ok for _, ok, _ in cek))

    def test_periksa_dokumen_hasil_revisi_asli_lulus_k12(self):
        cek = revisi.periksa_dokumen_hasil_revisi(revisi.ROOT / "docs" / "hasil-revisi.md")
        self.assertTrue(all(ok for _, ok, _ in cek), f"K12 gagal: {cek}")


if __name__ == "__main__":
    unittest.main()
