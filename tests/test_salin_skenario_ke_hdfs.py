"""Uji verifikasi T3a tanpa layanan Docker dan tanpa keluaran bukti."""
import hashlib
import io
from contextlib import redirect_stdout
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from scripts import salin_skenario_ke_hdfs as m


class UjiSalinSkenario(unittest.TestCase):
    def test_jalur_dan_penolakan_uts(self):
        with patch.object(m.config, 'UAS_ROOT', '/glc/uji'):
            self.assertTrue(m.jalur_tujuan('s4').endswith('/glc/uji/s4/csv/data.csv'))
        for root in ('/glc/raw', '/glc/delta', '/glc/parquet', '/glc', '/', '/glc/uji/../raw'):
            with patch.object(m.config, 'UAS_ROOT', root), self.assertRaises(ValueError):
                m.jalur_tujuan('s1')

    def test_sumber_hilang_tidak_menulis(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(m, 'ROOT', Path(tmp)), patch.object(m, 'salin') as salin:
            with self.assertRaises(ValueError):
                m.jalankan('semua')
            salin.assert_not_called()

    def test_verifikasi_byte_bukan_ukuran_saja(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / 's1.csv'
            p.write_bytes(b'a,b\n')
            for remote, ok in ((b'a,b\n', True), (b'a,c\n', False)):
                def docker(args, check=True):
                    if '-test' in args:
                        return subprocess.CompletedProcess(args, 0, '')
                    if '-stat' in args:
                        return subprocess.CompletedProcess(args, 0, str(len(remote)))
                    self.assertIn('pipefail', args)
                    return subprocess.CompletedProcess(args, 0, hashlib.sha256(remote).hexdigest() + '  -')
                with patch.object(m, 'docker', side_effect=docker):
                    self.assertEqual(m.periksa('s1', p, '/glc/uji/s1/csv/data.csv', lambda s: None), ok)

    def test_perintah_gagal_tidak_diloloskan(self):
        gagal = subprocess.CompletedProcess([], 1, '', 'cat gagal')
        with patch.object(m.subprocess, 'run', return_value=gagal), self.assertRaises(RuntimeError):
            m.docker(['hdfs', 'dfs', '-cat', '/hilang'])

    def test_mount_berbeda_tidak_menulis(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / 's1.csv'
            p.write_bytes(b'asli')
            with patch.object(m, 'docker', return_value=subprocess.CompletedProcess([], 0, 'salah  sumber')) as docker:
                with self.assertRaises(ValueError):
                    m.salin('s1', p, '/glc/uji/s1/csv/data.csv')
                self.assertEqual(docker.call_count, 1)

    def test_cli_gagal_dan_log_dilarang(self):
        with patch.object(m, 'jalankan', return_value=False), redirect_stdout(io.StringIO()):
            self.assertEqual(m.main(['--skenario', 's1']), 1)
        with redirect_stdout(io.StringIO()), patch('sys.stderr', io.StringIO()), self.assertRaises(SystemExit) as e:
            m.main(['--skenario', 's1', '--log', 'results/salah.log'])
        self.assertEqual(e.exception.code, 2)


if __name__ == '__main__':
    unittest.main()
