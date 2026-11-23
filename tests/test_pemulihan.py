"""Uji unit untuk kartu cadangan P1 (redis/pemulihan.py) tanpa Docker atau server Redis."""
import csv
import importlib.util
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


def _muat_pemulihan():
    spec = importlib.util.spec_from_file_location("pemulihan_mod", ROOT / "redis" / "pemulihan.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TestPemulihanP1(unittest.TestCase):
    def setUp(self):
        self.mod = _muat_pemulihan()

    def test_tolak_db_0_dan_parse_loading(self):
        with self.assertRaises(ValueError):
            self.mod.validasi_db_uas(0)
        self.mod.validasi_db_uas(1)
        self.mod.validasi_db_uas(2)
        self.assertEqual(self.mod.parse_loading("loading:0\nrdb_changes:0\n"), 0)
        self.assertEqual(self.mod.parse_loading("loading:1\n"), 1)

    def test_uji_gagal_flushall_mengubah_db0(self):
        # Uji gagal P1: jika FLUSHALL menghapus db 0 (11035 -> 0), K2 harus GAGAL.
        _, ok_aman, _ = self.mod.periksa_k2_db0(11035, 11035)
        self.assertTrue(ok_aman)
        _, ok_rusak, _ = self.mod.periksa_k2_db0(11035, 0)
        self.assertFalse(ok_rusak)

    def test_periksa_pemulihan_csv_lengkap_dan_kurang(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "pemulihan.csv"
            cols = ["waktu_utc", "skenario", "jenis", "kunci_sebelum", "kunci_sesudah", "detik", "used_memory"]
            rows = []
            for s in ("s1", "s2", "s3", "s4"):
                for j in ("bangun-ulang", "kill"):
                    rows.append({
                        "waktu_utc": "2026-11-21T12:00:00Z", "skenario": s, "jenis": j,
                        "kunci_sebelum": "11452", "kunci_sesudah": "11452", "detik": "2.500", "used_memory": "8000000",
                    })
            with p.open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=cols, lineterminator="\n")
                w.writeheader()
                w.writerows(rows)
            self.assertTrue(all(ok for _, ok, _ in self.mod.periksa_pemulihan_csv(p)))

            # Hapus 1 baris -> K1 gagal.
            with p.open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=cols, lineterminator="\n")
                w.writeheader()
                w.writerows(rows[:-1])
            self.assertFalse(all(ok for _, ok, _ in self.mod.periksa_pemulihan_csv(p)))


if __name__ == "__main__":
    unittest.main()
