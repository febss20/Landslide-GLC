"""Pemeriksa independen C12 memakai CSV dan Decimal, tanpa Spark."""
import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import os
from pathlib import Path
import sys

ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT_DIR))
from common.kolom import KOLOM_BERSIH, FAKTOR_SKENARIO




def sha256(jalur):
    h = hashlib.sha256()
    with Path(jalur).open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def baca_sumber(jalur, jumlah=11033):
    with Path(jalur).open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != KOLOM_BERSIH:
            raise ValueError("Header sumber harus 23 kolom bersih")
        rows = list(reader)
    if len(rows) != jumlah or any(None in r or None in r.values() for r in rows):
        raise ValueError("Jumlah atau struktur record sumber salah")
    ids = [int(r["event_id"]) for r in rows]
    if len(set(ids)) != jumlah or any(not 0 < i < 1_000_000 for i in ids):
        raise ValueError("ID sumber tidak unik atau di luar rentang")
    for r in rows:
        d = datetime.strptime(r["event_date"], "%Y-%m-%d %H:%M:%S")
        if (r["is_synthetic"] != "false" or r["source_event_id"] != r["event_id"]
                or int(r["tahun"]) != d.year or int(r["bulan"]) != d.month):
            raise ValueError("Sumber bukan S1 bersih")
        for k, batas in [("latitude",90),("longitude",180)]:
            v = Decimal(r[k])
            if not v.is_finite() or abs(v) > batas:
                raise ValueError("Koordinat sumber tidak valid")
    if jumlah == 11033 and sum(int(r["fatality_count"] or 0) for r in rows) != 31061:
        raise ValueError("Total korban sumber berbeda dari Lampiran B")
    return rows


def periksa(jalur, sumber, faktor, jumlah=11033):
    rows = baca_sumber(sumber, jumlah)
    acuan = {int(r["event_id"]): r for r in rows}
    indeks = {k:i for i,k in enumerate(KOLOM_BERSIH)}
    counts = {k:Counter() for k in ("tahun","country_code","landslide_category")}
    target = {k:Counter(r[k] for r in rows) for k in counts}
    ubah = {"event_id","latitude","longitude","event_date","bulan","is_synthetic","source_event_id"}
    tetap = [k for k in KOLOM_BERSIH if k not in ubah]
    salah = Counter()
    contoh = []
    ids = set()
    total = sintetis = korban = 0
    def catat(k, eid):
        salah[k] += 1
        if len(contoh) < 8:
            contoh.append((k, eid))
    with Path(jalur).open(encoding="utf-8",newline="") as f:
        reader = csv.reader(f)
        if next(reader,None) != KOLOM_BERSIH:
            raise ValueError("Header keluaran berbeda dari kontrak")
        for n, nilai in enumerate(reader):
            total += 1
            if len(nilai) != 23:
                catat("struktur", n)
                continue
            r = dict(zip(KOLOM_BERSIH, nilai))
            try:
                eid = int(r["event_id"])
                sid = int(r["source_event_id"])
                k, dasar = divmod(eid, 1_000_000)
                if eid in ids: catat("id_ganda",eid)
                ids.add(eid)
                korban += int(r["fatality_count"] or 0)
                for col in counts: counts[col][r[col]] += 1
                if n < jumlah:
                    if r != rows[n]: catat("asli",eid)
                    continue
                sintetis += r["is_synthetic"] == "true"
                # Posisi salinan juga menjamin setiap pasangan asal dan k ada sekali.
                expected_k = n // jumlah
                expected_sid = int(rows[n % jumlah]["event_id"])
                if not (1 <= k < faktor and dasar == sid == expected_sid and k == expected_k):
                    catat("rumus",eid)
                if sid not in acuan:
                    catat("asal",eid)
                    continue
                a = acuan[sid]
                d = datetime.strptime(r["event_date"], "%Y-%m-%d %H:%M:%S")
                if not (r["event_date"][:4] == a["event_date"][:4] and r["event_date"][11:] == a["event_date"][11:]
                        and d.day <= 28 and int(r["bulan"]) == d.month and int(r["tahun"]) == d.year):
                    catat("tanggal",eid)
                for col,batas in [("latitude",90),("longitude",180)]:
                    v,asal = Decimal(r[col]),Decimal(a[col])
                    if not v.is_finite():
                        catat("koordinat",eid)
                        continue
                    jarak = abs(v-asal)
                    if col == "longitude": jarak = min(jarak,Decimal(360)-jarak)
                    if abs(v)>batas or jarak>Decimal("0.5") or v.as_tuple().exponent != -5:
                        catat("koordinat",eid)
                if any(r[col] != a[col] for col in tetap): catat("kolom_lain",eid)
            except (ValueError, ArithmeticError):
                catat("nilai", n)
    # Sumber disalin byte demi byte termasuk header dan semua multiline.
    with Path(sumber).open("rb") as f, Path(jalur).open("rb") as g:
        identik = True
        for chunk in iter(lambda:f.read(1024*1024),b""):
            if g.read(len(chunk)) != chunk: identik = False
    target_korban = sum(int(r["fatality_count"] or 0) for r in rows)*faktor
    hasil = [
        ("K1 jumlah", total == jumlah*faktor, total),
        ("K2 ID unik", len(ids)==total and not salah["struktur"] and not salah["nilai"], len(ids)),
        ("K3 byte asli", identik and not salah["asli"], identik),
        ("K4 rumus", not salah["rumus"] and not salah["asal"] and not salah["nilai"], salah["rumus"]),
        ("K5 sintetis", sintetis==jumlah*(faktor-1), sintetis),
        ("K6 korban", korban==target_korban, korban),
        ("K7 distribusi", all(counts[k]==Counter({v:c*faktor for v,c in target[k].items()}) for k in counts), {k:len(c) for k,c in counts.items()}),
        ("K8 tanggal", not salah["tanggal"] and not salah["nilai"], salah["tanggal"]),
        ("K9 koordinat", not salah["koordinat"] and not salah["nilai"], salah["koordinat"]),
        ("K10 kolom lain", not salah["kolom_lain"] and not salah["struktur"] and not salah["nilai"], salah["kolom_lain"]),
    ]
    return hasil, contoh


def cetak_hasil(hasil, contoh):
    for nama, ok, isi in hasil:
        print(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {isi}")
    if contoh: print("Contoh kesalahan",contoh)
    baik = all(ok for _,ok,_ in hasil)
    print("KESIMPULAN T2:","LULUS" if baik else "GAGAL")
    return baik


class Log:
    """Salin stdout ke log tanpa menutup stdout pemanggil."""
    def __init__(self, jalur):
        self.asli = sys.stdout
        self.f = None
        if jalur:
            p = Path(jalur).resolve()
            results = ROOT_DIR / "results"
            if p == results or results in p.parents:
                raise ValueError("Log tidak boleh di results")
            p.parent.mkdir(parents=True,exist_ok=True)
            self.f = p.open("a",encoding="utf-8")
    def write(self,s):
        self.asli.write(s)
        if self.f: self.f.write(s)
    def flush(self):
        self.asli.flush()
        if self.f: self.f.flush()
    def __enter__(self):
        sys.stdout=self
        print("# Tanggal UTC",datetime.now(timezone.utc).isoformat())
        print("# Pelaksana Project Lead bersama asisten, peran DCE")
        print("# Komit",os.getenv("KOMIT_SUMBER","lihat log pengujian host"))
        print("# Perintah", " ".join(sys.argv))
        for n in ["scripts/data/generate.py","scripts/data/periksa_skenario.py"]:
            print("# SHA256 kode",n,sha256(ROOT_DIR/n))
        return self
    def __exit__(self,*args):
        sys.stdout=self.asli
        if self.f: self.f.close()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--skenario",choices=["s2","s3","s4"],required=True)
    p.add_argument("--log",type=Path)
    a=p.parse_args()
    with Log(a.log):
        try:
            jalur=ROOT_DIR/"data/generated"/(a.skenario+".csv")
            hasil,contoh=periksa(jalur,ROOT_DIR/"data/generated/s1.csv",FAKTOR_SKENARIO[a.skenario])
            print("Ukuran byte",jalur.stat().st_size)
            print("SHA256",sha256(jalur))
            return 0 if cetak_hasil(hasil,contoh) else 1
        except (OSError, ValueError, ArithmeticError) as e:
            print("[ GAGAL ]",e)
            return 1


if __name__=="__main__":
    sys.exit(main())
