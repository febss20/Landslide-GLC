"""Uji unit untuk benchmark/q1_q3.py (tanpa membutuhkan Spark atau Redis)."""
import csv
from pathlib import Path
import tempfile
import unittest

from benchmark import catat, q1_q3
from common.kolom import FAKTOR_SKENARIO


class TestQ1Q3(unittest.TestCase):
    def test_anchor_dan_acuan_korban(self):
        self.assertEqual(q1_q3.anchor_event_id("s1"), 4924)
        self.assertEqual(q1_q3.anchor_event_id("s2"), 9004924)
        self.assertEqual(q1_q3.anchor_event_id("s3"), 49004924)
        self.assertEqual(q1_q3.anchor_event_id("s4"), 99004924)
        self.assertEqual(q1_q3.korban_q1_acuan("s1"), 5001)
        for s in ("s2", "s3", "s4"):
            self.assertEqual(q1_q3.korban_q1_acuan(s), 5000)

    def test_validasi_db_dan_root(self):
        with self.assertRaises(ValueError):
            q1_q3.validasi_db_uas(0)
        q1_q3.validasi_db_uas(1)
        q1_q3.validasi_db_uas(2)
        with self.assertRaises(ValueError):
            q1_q3.validasi_uas_root("/glc/delta")
        q1_q3.validasi_uas_root("/glc/uas")

    def test_normalisasi_q3_setara(self):
        redis_ringkas = {"jumlah": "5", "korban": "12", "pemicu:rain": "3", "pemicu:kosong": "2"}
        redis_terbaru = ["200", "100"]
        spark_pemicu = [
            {"pemicu": "rain", "jumlah": 3, "korban": 10},
            {"pemicu": "kosong", "jumlah": 2, "korban": 2},
        ]
        spark_terbaru = [{"event_id": 200}, {"event_id": 100}]
        self.assertEqual(
            q1_q3.normalisasi_q3_redis(redis_ringkas, redis_terbaru),
            q1_q3.normalisasi_q3_spark(spark_pemicu, spark_terbaru),
        )

    def test_periksa_kesamaan_tiga_storage_lulus_dan_gagal(self):
        contoh_q1 = {"korban": "5001", "kode": "IN"}
        contoh_q2g = [("4924", 5001), ("6009", 2100)]
        contoh_q2n = [("100", 50)]
        contoh_q3 = {"jumlah": 410, "korban": 1815, "pemicu": {"rain": 100}, "terbaru": ["999"]}

        with tempfile.TemporaryDirectory() as td:
            a4 = Path(td) / "a4.csv"
            with a4.open("w", encoding="utf-8", newline="") as f:
                w = csv.writer(f)
                w.writerow(["versi", "lingkup", "peringkat", "event_id", "judul", "korban", "kode"])
                w.writerow(["v5", "global", "1", "4924", "Kedarnath", "5001", "IN"])
                w.writerow(["v5", "global", "2", "6009", "Abi Barik", "2100", "AF"])
                w.writerow(["v5", "ID", "1", "100", "Contoh", "50", "ID"])

            jawaban = {
                st: {"Q1": dict(contoh_q1), "Q2g": list(contoh_q2g), "Q2n": list(contoh_q2n), "Q3": dict(contoh_q3)}
                for st in q1_q3.STORAGE_Q13
            }
            hasil = q1_q3.periksa_kesamaan_tiga_storage("s1", jawaban, jalur_a4=a4)
            self.assertTrue(all(ok for _, ok, _ in hasil), hasil)

            # Uji gagal: Redis v0 berbeda dengan Delta v5 pada Q2g.
            jawaban_salah = {
                "redis": {"Q1": {"korban": "5000", "kode": "IN"}, "Q2g": [("4924", 5000), ("6009", 2100)], "Q2n": list(contoh_q2n), "Q3": dict(contoh_q3)},
                "delta": dict(jawaban["delta"]),
                "parquet": dict(jawaban["parquet"]),
            }
            hasil_gagal = q1_q3.periksa_kesamaan_tiga_storage("s1", jawaban_salah, jalur_a4=a4)
            self.assertFalse(all(ok for _, ok, _ in hasil_gagal))

    def test_periksa_q1_q3_csv_lengkap_dan_uji_gagal(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "q1_q3.csv"
            kolom = catat.KOLOM_RESULTS["q1_q3.csv"]
            baris = []
            for s in FAKTOR_SKENARIO:
                params = q1_q3.parameter_query(s)
                for st in q1_q3.STORAGE_Q13:
                    if st in q1_q3.STORAGE_SPARK:
                        baris.append({
                            "waktu_utc": "2026-11-21T10:00:00Z", "skenario": s, "storage": st,
                            "query": "Q1", "parameter": params["Q1"], "cache": "startup",
                            "ulangan": "1", "ms": "1200.000", "baris_hasil": "1",
                        })
                    for q in q1_q3.DAFTAR_QUERY:
                        for i in range(1, 11):
                            baris.append({
                                "waktu_utc": "2026-11-21T10:00:00Z", "skenario": s, "storage": st,
                                "query": q, "parameter": params[q], "cache": "hangat",
                                "ulangan": str(i), "ms": "1.234", "baris_hasil": "10",
                            })
                        if st in q1_q3.STORAGE_SPARK:
                            for i in range(1, 4):
                                baris.append({
                                    "waktu_utc": "2026-11-21T10:00:00Z", "skenario": s, "storage": st,
                                    "query": q, "parameter": params[q], "cache": "dingin",
                                    "ulangan": str(i), "ms": "50.000", "baris_hasil": "10",
                                })

            with p.open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=kolom, lineterminator="\n")
                w.writeheader()
                w.writerows(baris)

            hasil = q1_q3.periksa_q1_q3_csv(p)
            self.assertTrue(all(ok for _, ok, _ in hasil), hasil)

            # Uji gagal: hapus 1 baris hangat -> 479 baris harus GAGAL.
            baris_kurang = [b for b in baris if not (b["skenario"] == "s1" and b["storage"] == "redis" and b["query"] == "Q1" and b["cache"] == "hangat" and b["ulangan"] == "10")]
            with p.open("w", encoding="utf-8", newline="") as f:
                w = csv.DictWriter(f, fieldnames=kolom, lineterminator="\n")
                w.writeheader()
                w.writerows(baris_kurang)
            hasil_kurang = q1_q3.periksa_q1_q3_csv(p)
            self.assertFalse(all(ok for _, ok, _ in hasil_kurang))

    def test_tolak_redis_dingin(self):
        with self.assertRaises(SystemExit) as ctx:
            q1_q3.main(["--skenario", "s1", "--storage", "redis", "--cache", "dingin"])
        self.assertEqual(ctx.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
