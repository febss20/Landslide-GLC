#!/usr/bin/env python3
"""Unit test untuk menguji fungsi-fungsi pembanding pada benchmark/cek_roundtrip.py.
Memenuhi kontrak pengujian UTS Performance Analyst.
"""

import os
import sys
import unittest
import tempfile
import csv

# Tambahkan direktori utama ke sys.path agar bisa mengimpor modul benchmark dan common
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from common.kolom import KOLOM_ASLI
from benchmark.cek_roundtrip import hitung_hash_record, normalisasi_record, jalankan_cek


class TestRoundtripChecker(unittest.TestCase):

    def setUp(self):
        """Menyiapkan data sampel sementara untuk pengujian."""
        self.temp_dir = tempfile.TemporaryDirectory()
        self.sumber_file = os.path.join(self.temp_dir.name, "sumber.csv")
        self.ekspor_identik = os.path.join(self.temp_dir.name, "ekspor_identik.csv")
        self.ekspor_beda_nilai = os.path.join(self.temp_dir.name, "ekspor_beda.csv")

        # Membuat baris sampel sederhana (31 kolom)
        self.row1 = {kol: f"val1_{kol}" for kol in KOLOM_ASLI}
        self.row1["event_id"] = "1001"
        self.row1["fatality_count"] = "5"
        self.row1["event_description"] = "Landslide near village\nSecond line description"  # Multiline

        self.row2 = {kol: f"val2_{kol}" for kol in KOLOM_ASLI}
        self.row2["event_id"] = "1002"
        self.row2["fatality_count"] = ""  # Kosong

        # Tulis file sumber sampel
        self._tulis_csv(self.sumber_file, [self.row1, self.row2])

    def tearDown(self):
        """Membersihkan file sementara setelah pengujian selesai."""
        self.temp_dir.cleanup()

    def _tulis_csv(self, path, rows):
        """Fungsi bantuan untuk menulis daftar dict ke file CSV."""
        with open(path, "w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=KOLOM_ASLI)
            writer.writeheader()
            for r in rows:
                writer.writerow(r)

    def test_hitung_hash_record(self):
        """Memastikan perhitungan SHA-256 konsisten dan sensitif terhadap perubahan nilai."""
        hash1 = hitung_hash_record(self.row1)
        hash2 = hitung_hash_record(self.row1)
        self.assertEqual(hash1, hash2, "Hash untuk record yang sama harus identik")

        # Ubah satu nilai dan pastikan hash berubah
        row_modified = self.row1.copy()
        row_modified["fatality_count"] = "6"
        hash_modified = hitung_hash_record(row_modified)
        self.assertNotEqual(hash1, hash_modified, "Hash harus berubah jika ada nilai sel yang berbeda")

    def test_normalisasi_record(self):
        """Memastikan urutan kolom dinormalisasi sesuai KOLOM_ASLI."""
        # Buat dictionary acak
        random_dict = {"event_id": "999", "latitude": "1.23", "source_name": "NASA"}
        norm = normalisasi_record(random_dict, list(random_dict.keys()))
        
        self.assertEqual(len(norm), len(KOLOM_ASLI))
        self.assertEqual(norm["event_id"], "999")
        self.assertEqual(norm["latitude"], "1.23")
        self.assertEqual(norm["event_title"], "", "Kolom yang tidak ada di masukan harus diisi string kosong")

    def test_jalankan_cek_lulus(self):
        """Pengujian integrasi: membandingkan sumber dengan ekspor yang identik."""
        self._tulis_csv(self.ekspor_identik, [self.row1, self.row2])
        
        # Jalankan pengecekan roundtrip (jumlah diharapkan = 2)
        code = jalankan_cek(
            sumber_path=self.sumber_file,
            ekspor_path=self.ekspor_identik,
            nama_storage="test_storage",
            jumlah_diharapkan=2
        )
        self.assertEqual(code, 0, "Roundtrip check harus mengembalikan kueri lulus (0) untuk data identik")

    def test_jalankan_cek_gagal_beda_nilai(self):
        """Pengujian integrasi: membandingkan sumber dengan ekspor yang nilainya diubah."""
        row2_modified = self.row2.copy()
        row2_modified["fatality_count"] = "10"  # Mengubah nilai yang awalnya kosong
        self._tulis_csv(self.ekspor_beda_nilai, [self.row1, row2_modified])

        code = jalankan_cek(
            sumber_path=self.sumber_file,
            ekspor_path=self.ekspor_beda_nilai,
            nama_storage="test_storage_fail",
            jumlah_diharapkan=2
        )
        self.assertEqual(code, 1, "Roundtrip check harus mengembalikan kueri gagal (1) jika ada nilai sel yang berbeda")


if __name__ == "__main__":
    unittest.main()