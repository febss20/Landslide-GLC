"""Uji unit fungsi murni T5 (analitik/agregat.py dan analitik/cek_agregat.py) tanpa Spark."""
import csv
import io
from contextlib import redirect_stdout
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from analitik import agregat, cek_agregat


def _baris_mentah(
    eid, tanggal, kat="landslide", pemicu="rain", ukuran="medium",
    korban="", kode="ID", negara="Indonesia", akurasi="5km", sumber="Berita A", judul="Judul",
):
    return {
        "event_id": str(eid),
        "event_date": tanggal,
        "landslide_category": kat,
        "landslide_trigger": pemicu,
        "landslide_size": ukuran,
        "fatality_count": str(korban),
        "country_code": kode,
        "country_name": negara,
        "location_accuracy": akurasi,
        "source_name": sumber,
        "event_title": judul,
    }


class UjiAgregat(unittest.TestCase):
    def test_validasi_akar_tolak_uts(self):
        for root_salah in ("/glc/raw", "/glc/delta", "/glc/parquet", "/tmp/uji"):
            with self.assertRaises(ValueError):
                agregat.validasi_akar(root_salah, "AGREGAT_ROOT")
        agregat.validasi_akar("/glc/agregat", "AGREGAT_ROOT")

    def test_hitung_agregat_python_kosong_dan_tiebreak(self):
        data = [
            _baris_mentah(9, "07/01/2010 12:00:00 AM", korban="10", kode="CZ", negara="Czech Republic", akurasi="exact"),
            _baris_mentah(100, "07/02/2010 12:00:00 AM", korban="10", kode="CZ", negara="Czechia", akurasi="25km"),
            _baris_mentah(5, "07/03/2010 12:00:00 AM", korban="", kat="", pemicu="", ukuran="", kode="", negara="", akurasi="", sumber="Berita B"),
        ]
        peta = cek_agregat.hitung_agregat_python(data, label_versi="v0")
        # Tie-break skor 10 sama: event_id sebagai teks "9" > "100" sesuai ZREVRANGE Redis (bagian 2.5).
        self.assertEqual(peta["a4"][("v0", "global", "1")]["event_id"], "9")
        self.assertEqual(peta["a4"][("v0", "global", "2")]["event_id"], "100")
        # Kode kosong menjadi XX ("Tanpa negara"), kategori/pemicu/ukuran/akurasi kosong menjadi "kosong".
        self.assertEqual(peta["a3"][("v0", "XX")]["negara"], "Tanpa negara")
        self.assertEqual(peta["b1"][("v0", "kosong", "kosong")]["terisi"], "0")
        self.assertEqual(peta["b1"][("v0", "kosong", "kosong")]["rata_korban"], "")
        self.assertEqual(peta["b1"][("v0", "kosong", "kosong")]["proporsi_berkorban"], "")
        self.assertEqual(peta["b4"][("v0", "CZ")]["proporsi_exact"], "0.500000")
        self.assertEqual(peta["b4"][("v0", "CZ")]["proporsi_25km_lebih"], "0.500000")

    def test_cek_agregat_deteksi_selisih_nilai(self):
        data = [_baris_mentah(1, "07/01/2010 12:00:00 AM", korban="5")]
        acuan = cek_agregat.hitung_agregat_python(data, label_versi="v0")
        ok, _ = cek_agregat.bandingkan_peta(acuan["a1"], acuan["a1"], "a1")
        self.assertTrue(ok)
        rusak = {k: dict(v) for k, v in acuan["a1"].items()}
        for v in rusak.values():
            v["korban"] = "6"
        ok_gagal, _ = cek_agregat.bandingkan_peta(rusak, acuan["a1"], "a1")
        self.assertFalse(ok_gagal)

    def test_log_di_results_dan_tanpa_filter_tanpa_guard_ditolak(self):
        with redirect_stdout(io.StringIO()), patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as e1:
            agregat.main(["--versi", "v0", "--log", "results/salah.log"])
        self.assertEqual(e1.exception.code, 2)

        with redirect_stdout(io.StringIO()), patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as e2:
            agregat.main(["--versi", "v0", "--tanpa-filter-asli"])
        self.assertEqual(e2.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
