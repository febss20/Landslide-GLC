"""Uji benchmark/ringkas.py dengan data buatan di folder sementara (tanpa Spark, tanpa results/ proyek)."""
import os
import sys
import tempfile
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from benchmark import catat, ringkas  # noqa: E402


def q1(cache, ulangan, ms, query="Q1", storage="redis", skenario="s1"):
    return {"skenario": skenario, "storage": storage, "query": query, "parameter": "4924", "cache": cache,
            "ulangan": ulangan, "ms": ms, "baris_hasil": 1}


def q4(cache, ulangan, ms, versi="v0", storage="delta", skenario="s1"):
    return {"skenario": skenario, "storage": storage, "versi": versi, "cache": cache, "ulangan": ulangan,
            "ms": ms, "baris_hasil": 112}


class UjiRingkas(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name

    def tearDown(self):
        self._tmp.cleanup()

    def isi_q4(self, ms_hangat):
        for i, ms in enumerate(ms_hangat, 1):
            catat.tambah_baris("q4.csv", q4("hangat", i, ms), self.dir)

    def test_p50_p95_sepuluh_ulangan(self):
        self.isi_q4([100, 90, 80, 70, 60, 50, 40, 30, 20, 10])
        keluaran, peringatan, dibaca = ringkas.ringkas(self.dir)
        self.assertEqual(dibaca, ["q4.csv"])
        self.assertEqual(len(keluaran), 1)
        r = keluaran[0]
        self.assertEqual((r["n"], r["p50_ms"], r["p95_ms"]), (10, 50, 100))
        self.assertEqual((r["query"], r["versi"], r["cache"]), ("Q4", "v0", "hangat"))
        self.assertEqual(peringatan, [])

    def test_pemanasan_tidak_ikut(self):
        self.isi_q4([10] * 10)
        catat.tambah_baris("q4.csv", q4("pemanasan", 0, 99999), self.dir)
        keluaran, _, _ = ringkas.ringkas(self.dir)
        self.assertEqual([r["cache"] for r in keluaran], ["hangat"])
        self.assertEqual(keluaran[0]["p95_ms"], 10)

    def test_q1_q3_diberi_versi_v5_dan_dikelompokkan_per_query(self):
        for i in range(1, 11):
            catat.tambah_baris("q1_q3.csv", q1("hangat", i, i), self.dir)
            catat.tambah_baris("q1_q3.csv", q1("hangat", i, i * 10, query="Q3"), self.dir)
        catat.tambah_baris("q1_q3.csv", q1("startup", 1, 5000.0, storage="delta"), self.dir)
        keluaran, _, _ = ringkas.ringkas(self.dir)
        kunci = {(r["storage"], r["query"], r["cache"]): r for r in keluaran}
        self.assertEqual(kunci[("redis", "Q1", "hangat")]["p50_ms"], 5)
        self.assertEqual(kunci[("redis", "Q3", "hangat")]["p50_ms"], 50)
        self.assertEqual(kunci[("delta", "Q1", "startup")]["n"], 1)
        self.assertTrue(all(r["versi"] == "v5" for r in keluaran))

    def test_peringatan_jumlah_ulangan(self):
        self.isi_q4([1, 2, 3])
        catat.tambah_baris("q4.csv", q4("dingin", 1, 5.0), self.dir)
        _, peringatan, _ = ringkas.ringkas(self.dir)
        self.assertEqual(len(peringatan), 2)  # hangat n=3 (harus 10) dan dingin n=1 (harus 3)

    def test_ms_nol_atau_negatif_menghentikan(self):
        self.isi_q4([10] * 9)
        catat.tambah_baris("q4.csv", q4("hangat", 10, 0.0), self.dir)
        with self.assertRaises(ValueError):
            ringkas.ringkas(self.dir)

    def test_urutan_tetap_dan_dua_kali_jalan_identik(self):
        self.isi_q4([3, 1, 2] * 3 + [5])
        catat.tambah_baris("q4.csv", q4("hangat", 1, 7.0, storage="parquet", skenario="s2"), self.dir)
        catat.tulis_ulang("ringkasan.csv", ringkas.ringkas(self.dir)[0], self.dir)
        with open(os.path.join(self.dir, "ringkasan.csv"), "rb") as f:
            pertama = f.read()
        catat.tulis_ulang("ringkasan.csv", ringkas.ringkas(self.dir)[0], self.dir)
        with open(os.path.join(self.dir, "ringkasan.csv"), "rb") as f:
            self.assertEqual(pertama, f.read())

    def test_tanpa_berkas_mentah_tidak_ada_yang_dibaca(self):
        self.assertEqual(ringkas.ringkas(self.dir)[2], [])


if __name__ == "__main__":
    unittest.main()
