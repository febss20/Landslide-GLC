"""Uji cleaning bertipe, tanpa mengubah perilaku pembaca mentah."""
import csv
import importlib.util
from pathlib import Path
import tempfile
import unittest

ADA_SPARK = importlib.util.find_spec("pyspark") is not None


@unittest.skipUnless(ADA_SPARK, "pyspark tidak terpasang")
class UjiBersihkan(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from common.spark import buat_spark
        cls.spark=buat_spark("uji-T1",delta=False)
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def df(self, **ubah):
        from common.kolom import KOLOM_ASLI
        from common.baca_csv import SKEMA_MENTAH
        r=dict.fromkeys(KOLOM_ASLI, "")
        r.update(event_id="684", event_date="08/01/2008 12:00:00 AM",source_name=" sumber ",latitude="1.25",longitude="-2.5",event_title=" judul ",event_description='baris satu\n"baris dua", selesai')
        r.update(ubah)
        return self.spark.createDataFrame([r],SKEMA_MENTAH)

    def test_tipe_null_teks_dan_tanggal(self):
        from common.baca_csv import bersihkan, SKEMA_BERSIH
        d=bersihkan(self.df())
        self.assertEqual(d.dtypes, [(f.name,f.dataType.simpleString()) for f in SKEMA_BERSIH])
        r=d.first()
        self.assertEqual(str(r.event_date),"2008-08-01 00:00:00")
        self.assertEqual((r.tahun,r.bulan,r.source_event_id,r.is_synthetic),(2008,8,684,False))
        self.assertIsNone(r.fatality_count)
        self.assertEqual(r.event_title," judul ")
        self.assertEqual(r.source_name," sumber ")

    def test_pm(self):
        from common.baca_csv import bersihkan
        self.assertEqual(bersihkan(self.df(event_date="08/01/2008 01:05:00 PM")).first().event_date.hour,13)

    def test_angka_rusak_ditolak(self):
        from common.baca_csv import bersihkan
        with self.assertRaises(ValueError): bersihkan(self.df(fatality_count="abc"))

    def test_wajib_kosong_ditolak(self):
        from common.baca_csv import bersihkan
        with self.assertRaises(ValueError): bersihkan(self.df(event_id=""))

    def test_csv_baca_balik_dan_header_salah(self):
        from common.baca_csv import bersihkan,tulis_csv_bersih,baca_csv_bersih
        d=bersihkan(self.df())
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp)/"hasil"
            tulis_csv_bersih(d,str(folder))
            parts=list(folder.glob("part-*.csv"))
            self.assertEqual(len(parts),1)
            kembali=baca_csv_bersih(self.spark,str(folder)).collect()
            self.assertEqual(kembali,d.collect())
            with parts[0].open(encoding="utf-8",newline="") as f: rows=list(csv.reader(f))
            rows[0].append("tambahan")
            rows[1].append("x")
            rusak=Path(tmp)/"rusak.csv"
            with rusak.open("w",encoding="utf-8",newline="") as f: csv.writer(f).writerows(rows)
            with self.assertRaises(Exception): baca_csv_bersih(self.spark,str(rusak)).collect()


if __name__=="__main__":
    unittest.main()
