"""Uji unit fungsi murni U1 (benchmark/ukuran.py) tanpa Spark dan tanpa Docker."""
import io
from contextlib import redirect_stdout
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from benchmark import catat, ukuran


def _baris(skenario, storage, tahap, byte_data, byte_log, byte_total, jumlah_file, jumlah_kunci, byte_csv):
    return {
        "waktu_utc": "2026-11-21T03:45:00Z",
        "skenario": skenario,
        "storage": storage,
        "tahap": tahap,
        "byte_data": byte_data,
        "byte_log": byte_log,
        "byte_total": byte_total,
        "jumlah_file": jumlah_file,
        "jumlah_kunci": jumlah_kunci,
        "byte_csv_sumber": byte_csv,
        "rasio_csv": ukuran.hitung_rasio(byte_total, byte_csv),
    }


class UjiUkuran(unittest.TestCase):
    def test_validasi_uas_root_dan_db_nol(self):
        with self.assertRaises(ValueError):
            ukuran.validasi_db_uas(0)
        ukuran.validasi_db_uas(1)
        for root_salah in ("/glc/raw", "/glc/delta", "/glc/parquet", "/tmp/uji"):
            with self.assertRaises(ValueError):
                ukuran.validasi_uas_root(root_salah)

    def test_periksa_ukuran_v0_lulus_dan_deteksi_delta_mengecil(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(catat, "RESULTS_DIR", Path(tmp)):
            for s, csv_b in (("s1", 6060311), ("s2", 60928456), ("s3", 305227354), ("s4", 610600567)):
                catat.tambah_baris("ukuran.csv", _baris(s, "delta", "v0", 2000, 100, 2100, 22, "", csv_b))
                catat.tambah_baris("ukuran.csv", _baris(s, "parquet", "v0", 2000, 0, 2000, 22, "", csv_b))
            catat.tambah_baris("ukuran.csv", _baris("s4", "redis", "v0", "", "", 695361992, "", 1103717, 610600567))

            p = Path(tmp) / "ukuran.csv"
            hasil = ukuran.periksa_ukuran_csv(p, tahap_wajib="v0")
            self.assertTrue(all(ok for _, ok, _ in hasil), hasil)

            # Tambah r1 naik lalu r2 turun (seperti sesudah VACUUM): K2 harus GAGAL.
            catat.tambah_baris("ukuran.csv", _baris("s1", "delta", "r1", 4000, 200, 4200, 44, "", 6060311))
            catat.tambah_baris("ukuran.csv", _baris("s1", "delta", "r2", 2000, 300, 2300, 23, "", 6060311))
            hasil_turun = dict((k, ok) for k, ok, _ in ukuran.periksa_ukuran_csv(p, tahap_wajib="v0"))
            self.assertFalse(hasil_turun["K2 Delta tidak mengecil"])

    def test_periksa_rasio_salah_gagal(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(catat, "RESULTS_DIR", Path(tmp)):
            b = _baris("s4", "redis", "v0", "", "", 1000, "", 10, 2000)
            b["rasio_csv"] = "0.999999"
            catat.tambah_baris("ukuran.csv", b)
            hasil = dict((k, ok) for k, ok, _ in ukuran.periksa_ukuran_csv(Path(tmp) / "ukuran.csv", tahap_wajib="v0"))
            self.assertFalse(hasil["K3 rasio dan komponen ukuran"])

    def test_parse_fsck_replikasi(self):
        teks_ok = "Status: HEALTHY\n Total files:\t22\n Under-replicated blocks:\t0\n Missing blocks:\t0\n Corrupt blocks:\t0\n Average block replication:\t1.0\n"
        info = ukuran.parse_fsck(teks_ok)
        self.assertTrue(info["healthy"])
        self.assertEqual(info["avg_replication"], 1.0)
        self.assertEqual(info["under_replicated"], 0)

    def test_log_di_results_ditolak(self):
        with redirect_stdout(io.StringIO()), patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as e:
            ukuran.main(["--periksa", "results/ukuran.csv", "--log", "results/salah.log"])
        self.assertEqual(e.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
