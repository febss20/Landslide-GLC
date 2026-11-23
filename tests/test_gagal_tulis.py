"""Uji unit untuk kartu cadangan G1 (delta/gagal_tulis.py) tanpa Spark."""
import importlib.util
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


def _muat_gagal_tulis():
    spec = importlib.util.spec_from_file_location("gagal_tulis_mod", ROOT / "delta" / "gagal_tulis.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TestGagalTulisG1(unittest.TestCase):
    def setUp(self):
        self.mod = _muat_gagal_tulis()

    def test_validasi_jalur_dan_root(self):
        with self.assertRaises(ValueError):
            self.mod.validasi_uas_root("/glc/delta")
        self.mod.validasi_uas_root("/glc/uas")
        self.assertTrue(self.mod.jalur_g1_tabel("delta").endswith("/s2/g1/delta"))
        self.assertTrue(self.mod.jalur_g1_tabel("parquet").endswith("/s2/g1/parquet"))

    def test_periksa_bukti_g1_lulus_dan_uji_gagal_kill_sesudah_selesai(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            p_md = d / "gagal_tulis.md"
            p_log = d / "G1.log"
            p_md.write_text(
                "# G1\n\n| Storage | Sebelum | Sesudah |\n|---|---:|---:|\n"
                "| Delta | 110.330 | 110.330 |\n| Parquet | 110.330 | 110.330 |\n\n"
                "Riwayat Delta: versi 0 -> 0.\n",
                encoding="utf-8",
            )
            p_log.write_text(
                "# SIAPKAN delta versi_sebelum=[(0, 'WRITE')]\n"
                "# KILL_DELTA waktu_utc=2026-11-21T12:00:00Z part_baru_sebelum_kill=5 job_selesai_sebelum_kill=False\n"
                "# PERIKSA delta versi_sesudah=[(0, 'WRITE')]\n"
                "# KILL_PARQUET waktu_utc=2026-11-21T12:01:00Z part_baru_sebelum_kill=4 job_selesai_sebelum_kill=False\n"
                "[ LULUS ] K4 bersihkan s2/g1: masih_ada=False\n",
                encoding="utf-8",
            )
            hasil = self.mod.periksa_bukti_g1(p_md, p_log)
            self.assertTrue(all(ok for _, ok, _ in hasil), hasil)

            # Uji gagal G1: kill dilakukan setelah job selesai -> K1 harus GAGAL.
            p_log.write_text(
                "# SIAPKAN delta versi_sebelum=[(0, 'WRITE')]\n"
                "# KILL_DELTA waktu_utc=2026-11-21T12:00:00Z part_baru_sebelum_kill=0 job_selesai_sebelum_kill=True\n"
                "# PERIKSA delta versi_sesudah=[(1, 'WRITE')]\n"
                "# KILL_PARQUET waktu_utc=2026-11-21T12:01:00Z part_baru_sebelum_kill=0 job_selesai_sebelum_kill=True\n"
                "[ LULUS ] K4 bersihkan s2/g1: masih_ada=False\n",
                encoding="utf-8",
            )
            hasil_gagal = self.mod.periksa_bukti_g1(p_md, p_log)
            self.assertFalse(hasil_gagal[0][1])


if __name__ == "__main__":
    unittest.main()
