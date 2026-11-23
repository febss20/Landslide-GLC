"""Uji unit fungsi murni T3b (delta/muat_skenario.py) dan T3c (parquet/muat_skenario.py) tanpa Spark."""
import importlib.util
import io
from contextlib import redirect_stdout
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from benchmark import catat

ROOT = Path(__file__).resolve().parents[1]


def muat_modul(nama: str, jalur: Path):
    # Muat langsung dari jalur berkas karena folder delta/ tidak memiliki __init__.py (D11).
    spec = importlib.util.spec_from_file_location(nama, jalur)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


DELTA_MOD = muat_modul("delta_muat_skenario_uji", ROOT / "delta" / "muat_skenario.py")
PARQUET_MOD = muat_modul("parquet_muat_skenario_uji", ROOT / "parquet" / "muat_skenario.py")

CONTOH_FSCK_SEHAT = """
Status: HEALTHY
 Total files:	22
 Under-replicated blocks:	0 (0.0 %)
 Missing blocks:		0
 Corrupt blocks:		0
"""

CONTOH_FSCK_UNDER = """
Status: HEALTHY
 Total files:	22
 Under-replicated blocks:	3 (13.6 %)
 Missing blocks:		0
 Corrupt blocks:		0
"""


class UjiMuatSkenario(unittest.TestCase):
    def test_validasi_uas_root_dan_tujuan(self):
        for mod, dasar in ((DELTA_MOD, "delta"), (PARQUET_MOD, "parquet")):
            with patch.object(mod.config, "UAS_ROOT", "/glc/uji"):
                self.assertTrue(mod.selesaikan_tujuan("s1", dasar).endswith(f"/glc/uji/s1/{dasar}"))
                self.assertTrue(
                    mod.selesaikan_tujuan("s4", "q5_terkumpul").endswith(f"/glc/uji/s4/q5_terkumpul/{dasar}")
                )
            for root_salah in ("/glc/raw", "/glc/delta", "/glc/parquet", "/glc", "/tmp/uji"):
                with patch.object(mod.config, "UAS_ROOT", root_salah), self.assertRaises(ValueError):
                    mod.selesaikan_tujuan("s1", dasar)

    def test_parse_fsck_sehat_dan_under_replicated(self):
        for mod in (DELTA_MOD, PARQUET_MOD):
            sehat = mod.parse_fsck(CONTOH_FSCK_SEHAT)
            self.assertTrue(sehat["healthy"])
            self.assertEqual(sehat["under_replicated"], 0)
            self.assertEqual(sehat["total_files"], 22)

            rusak = mod.parse_fsck(CONTOH_FSCK_UNDER)
            self.assertEqual(rusak["under_replicated"], 3)

    def test_satu_bacaan_bersama_lulus_dan_gagal_baca_langsung(self):
        ok, _ = PARQUET_MOD.periksa_satu_bacaan([ROOT / "delta" / "muat_skenario.py", ROOT / "parquet" / "muat_skenario.py"])
        self.assertTrue(ok)

        with tempfile.TemporaryDirectory() as tmp:
            buruk = Path(tmp) / "pemuat_salah.py"
            buruk.write_text("df = spark.read.format('csv').load('x')\n", encoding="utf-8")
            ok_gagal, _ = PARQUET_MOD.periksa_satu_bacaan([buruk])
            self.assertFalse(ok_gagal)

    def test_periksa_load_csv(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(catat, "RESULTS_DIR", Path(tmp)):
            for i in range(1, 4):
                catat.tambah_baris("load.csv", {
                    "waktu_utc": "2026-11-21T02:00:00Z",
                    "skenario": "s1",
                    "storage": "delta",
                    "versi_sumber": "csv",
                    "ulangan": i,
                    "baris": 11033,
                    "detik": 10.5,
                    "baris_per_detik": "1050.762",
                    "catatan": "",
                })
            ok, _ = DELTA_MOD.periksa_load_csv(Path(tmp) / "load.csv", "s1", "delta", 11033, 3)
            self.assertTrue(ok)
            ok_kurang, _ = DELTA_MOD.periksa_load_csv(Path(tmp) / "load.csv", "s1", "delta", 11033, 4)
            self.assertFalse(ok_kurang)
            ok_salah, _ = DELTA_MOD.periksa_load_csv(Path(tmp) / "load.csv", "s1", "delta", 11032, 3)
            self.assertFalse(ok_salah)

    def test_log_di_results_ditolak(self):
        for mod in (DELTA_MOD, PARQUET_MOD):
            with redirect_stdout(io.StringIO()), patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as e:
                mod.main(["--skenario", "s1", "--log", "results/terlarang.log"])
            self.assertEqual(e.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
