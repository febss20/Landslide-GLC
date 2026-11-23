"""Uji unit M1 (benchmark/docker_stats.py) tanpa menyentuh results/ repositori."""
import io
from contextlib import redirect_stdout
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from benchmark import catat, docker_stats as ds


class UjiDockerStats(unittest.TestCase):
    def test_parse_byte_dan_mem_usage(self):
        self.assertEqual(ds.parse_byte("4GiB"), 4 * 1024 ** 3)
        self.assertEqual(ds.parse_byte("512MiB"), 512 * 1024 ** 2)
        self.assertEqual(ds.parse_byte("1.5GB"), 1500000000)
        self.assertEqual(ds.parse_byte("120B"), 120)
        mem, batas = ds.parse_mem_usage("269.7MiB / 4GiB")
        self.assertEqual(batas, 4 * 1024 ** 3)
        self.assertGreater(mem, 260 * 1024 ** 2)
        with self.assertRaises(ValueError):
            ds.parse_byte("tidak_valid")

    def test_parse_baris_stats_filter_proyek(self):
        baris_proyek = '{"Name":"glc-uts-spark-1","CPUPerc":"12.34%","MemUsage":"100MiB / 4GiB"}'
        hasil = ds.parse_baris_stats(baris_proyek, "L1_s1", "2026-11-21T02:00:00Z")
        self.assertEqual(hasil["container"], "glc-uts-spark-1")
        self.assertEqual(hasil["cpu_persen"], "12.34")
        self.assertEqual(hasil["mem_batas_byte"], 4 * 1024 ** 3)

        baris_lain = '{"Name":"lain-container-1","CPUPerc":"1.00%","MemUsage":"10MiB / 1GiB"}'
        self.assertIsNone(ds.parse_baris_stats(baris_lain, "L1_s1", "2026-11-21T02:00:00Z"))

    def test_periksa_berkas_lulus_dan_uji_gagal_dashboard(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(catat, "RESULTS_DIR", Path(tmp)):
            rel = "docker_stats/uji_sesi.csv"
            for ts in ("2026-11-21T02:00:00Z", "2026-11-21T02:00:02Z"):
                for nama in sorted(ds.CONTAINER_INTI):
                    catat.tambah_baris(rel, {
                        "waktu_utc": ts,
                        "sesi": "uji_sesi",
                        "container": nama,
                        "cpu_persen": "1.00",
                        "mem_byte": 1000000,
                        "mem_batas_byte": 4 * 1024 ** 3,
                    })
            p = Path(tmp) / rel
            hasil = ds.periksa_berkas(p)
            self.assertTrue(all(ok for _, ok, _ in hasil), hasil)

            # Uji gagal K4: container dashboard muncul di sesi benchmark.
            catat.tambah_baris(rel, {
                "waktu_utc": "2026-11-21T02:00:02Z",
                "sesi": "uji_sesi",
                "container": "glc-uts-dashboard-1",
                "cpu_persen": "0.50",
                "mem_byte": 500000,
                "mem_batas_byte": 4 * 1024 ** 3,
            })
            hasil_gagal = ds.periksa_berkas(p)
            self.assertFalse(dict((k, ok) for k, ok, _ in hasil_gagal)["K4 dashboard mati"])

            buf = io.StringIO()
            with redirect_stdout(buf):
                kode = ds.main(["--periksa", str(p)])
            self.assertEqual(kode, 1)
            self.assertIn("KESIMPULAN M1: GAGAL", buf.getvalue())

    def test_periksa_berkas_gagal_selang_dan_batas_beda(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(catat, "RESULTS_DIR", Path(tmp)):
            rel = "docker_stats/selang_besar.csv"
            for i, ts in enumerate(("2026-11-21T02:00:00Z", "2026-11-21T02:00:08Z")):
                for nama in sorted(ds.CONTAINER_INTI):
                    catat.tambah_baris(rel, {
                        "waktu_utc": ts,
                        "sesi": "selang_besar",
                        "container": nama,
                        "cpu_persen": "1.00",
                        "mem_byte": 1000000,
                        "mem_batas_byte": (4 if nama != "glc-uts-spark-1" or i == 0 else 2) * 1024 ** 3,
                    })
            hasil = dict((k, ok) for k, ok, _ in ds.periksa_berkas(Path(tmp) / rel))
            self.assertFalse(hasil["K2 kerapatan sampel"])
            self.assertFalse(hasil["K3 empat container inti dan batas memori sama"])

    def test_log_di_results_ditolak(self):
        with redirect_stdout(io.StringIO()), patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as e:
            ds.main(["--periksa", "x.csv", "--log", "results/salah.log"])
        self.assertEqual(e.exception.code, 2)

    def test_windows_memakai_create_no_window(self):
        import os
        import subprocess
        if os.name != "nt":
            self.skipTest("Khusus Windows")
        ok_proc = subprocess.CompletedProcess([], 0, '{"Name":"glc-uts-spark-1","CPUPerc":"1%","MemUsage":"1MiB / 4GiB"}\n', "")
        with patch.object(ds.subprocess, "run", return_value=ok_proc) as m_run:
            ds.ambil_stats("uji")
            self.assertEqual(m_run.call_args.kwargs.get("creationflags"), subprocess.CREATE_NO_WINDOW)
        with patch.object(ds.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, "python.exe 9999", "")) as m_run:
            self.assertTrue(ds.proses_hidup(9999))
            self.assertEqual(m_run.call_args.kwargs.get("creationflags"), subprocess.CREATE_NO_WINDOW)
        with patch.object(ds, "proses_hidup", return_value=True), patch.object(ds.subprocess, "run") as m_run:
            ds.hentikan_proses(9999)
            self.assertEqual(m_run.call_args.kwargs.get("creationflags"), subprocess.CREATE_NO_WINDOW)


if __name__ == "__main__":
    unittest.main()
