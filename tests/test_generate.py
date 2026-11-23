"""Uji generator dan pembanding T2, keluaran hanya di folder sementara."""
from contextlib import redirect_stdout
import csv
from decimal import Decimal
import io
from pathlib import Path
import random
import tempfile
import unittest
from unittest.mock import patch
from common.kolom import KOLOM_BERSIH
from scripts.data.generate import generate_dataset, id_salinan, pergeseran_koordinat, pergeseran_tanggal
from scripts.data.periksa_skenario import periksa


class Undian:
    def __init__(self,nilai): self.nilai,self.panggilan=nilai,0
    def uniform(self,*args):
        self.panggilan+=1
        return self.nilai


class UjiGenerate(unittest.TestCase):
    def test_id(self):
        self.assertEqual(id_salinan(11221,99),99011221)

    def test_tanggal(self):
        rng=random.Random(42)
        for _ in range(100):
            d=pergeseran_tanggal("2008-08-31 13:05:07",rng)
            self.assertEqual(d[:4],"2008")
            self.assertEqual(d[11:],"13:05:07")
            self.assertTrue(1<=int(d[5:7])<=12 and 1<=int(d[8:10])<=28)

    def test_batas_dan_undian(self):
        for asal,delta,jenis,harap in [("179.9",0.4,"lon","-179.70000"),("-179.9",-0.4,"lon","179.70000"),("89.9",0.4,"lat","90.00000"),("-89.9",-0.4,"lat","-90.00000"),("179.402164",-0.4999999,"lon","178.90217"),("-78.808062",0.4999999,"lon","-78.30807")]:
            rng=Undian(delta)
            got=pergeseran_koordinat(asal,0.5,rng,jenis)
            self.assertEqual(got,harap)
            self.assertEqual(rng.panggilan,1)
            d=abs(Decimal(asal)-Decimal(got))
            if jenis=="lon":d=min(d,360-d)
            self.assertLessEqual(d,Decimal("0.5"))

    def sumber(self,p):
        with p.open("w",encoding="utf-8",newline="") as f:
            w=csv.DictWriter(f,fieldnames=KOLOM_BERSIH,lineterminator="\n",quoting=csv.QUOTE_ALL)
            w.writeheader()
            for eid in (1,1001):
                r=dict.fromkeys(KOLOM_BERSIH,"")
                r.update(event_id=str(eid),source_event_id=str(eid),is_synthetic="false",event_date="2010-01-31 13:05:07",tahun="2010",bulan="1",latitude="1.123456789",longitude="179.402164",fatality_count="2",event_description=' a\n"b", c ',country_code="ID",landslide_category="slide")
                w.writerow(r)

    def test_determinisme_byte_dan_kerusakan(self):
        with tempfile.TemporaryDirectory() as t, redirect_stdout(io.StringIO()):
            p=Path(t)
            self.sumber(p/"s1.csv")
            a=generate_dataset(p/"s1.csv",p/"s2.csv",10,42,jumlah=2)
            b=generate_dataset(p/"s1.csv",p/"ulang.csv",10,42,jumlah=2)
            self.assertEqual(a["sha256"],b["sha256"])
            self.assertTrue((p/"s2.csv").read_bytes().startswith((p/"s1.csv").read_bytes()))
            with (p/"s2.csv").open(encoding="utf-8",newline="") as f: rows=list(csv.reader(f))
            for kolom,nilai,kriteria in [("bulan","12","K8"),("latitude","80.00000","K9"),("event_title","diubah","K10"),("is_synthetic","false","K5")]:
                salin=[r[:] for r in rows]
                salin[3][KOLOM_BERSIH.index(kolom)]=nilai
                with (p/"rusak.csv").open("w",encoding="utf-8",newline="") as f:csv.writer(f,lineterminator="\n").writerows(salin)
                hasil,_=periksa(p/"rusak.csv",p/"s1.csv",10,jumlah=2)
                self.assertFalse(next(ok for n,ok,_ in hasil if n.startswith(kriteria)))
            awal=(p/"s2.csv").read_bytes()
            with patch("scripts.data.generate.id_salinan",side_effect=lambda eid,k:eid*1000+k):
                with self.assertRaises(ValueError):generate_dataset(p/"s1.csv",p/"s2.csv",10,42,jumlah=2)
            self.assertEqual((p/"s2.csv").read_bytes(),awal)


if __name__=="__main__":
    unittest.main()
