"""Cleaning S1 dan pemeriksaan independen CSV sesuai kartu T1."""
import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common.kolom import KOLOM_BERSIH

TEKS = "event_title event_description landslide_category landslide_trigger landslide_size landslide_setting country_name country_code admin_division_name location_accuracy storm_name source_name event_import_source".split()


def periksa_csv(keluaran, sumber):
    with Path(sumber).open(encoding="utf-8", newline="") as f:
        asli = list(csv.DictReader(f))
    with Path(keluaran).open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        rows = list(reader)
    acuan = {r["event_id"]: r for r in asli}
    ids = [r.get("event_id") for r in rows]
    hasil = [("K1 baris", len(rows) == 11033, len(rows)),
             ("K2 header", header == KOLOM_BERSIH, header),
             ("K3 event_id", len(set(ids)) == len(ids) and set(ids) == set(acuan), len(set(ids)))]
    if header != KOLOM_BERSIH or not set(ids) <= set(acuan):
        return hasil
    tanggal = all(r["event_date"] == datetime.strptime(acuan[r["event_id"]]["event_date"], "%m/%d/%Y %I:%M:%S %p").strftime("%Y-%m-%d %H:%M:%S") for r in rows)
    hasil.append(("K4 tanggal", tanggal, next((r["event_date"] for r in rows if r["event_id"] == "684"), "tidak ada")))
    for k, fmt, no in [("tahun", "%Y", 5), ("bulan", "%m", 6)]:
        target = Counter(str(int(datetime.strptime(r["event_date"], "%m/%d/%Y %I:%M:%S %p").strftime(fmt))) for r in asli)
        got = Counter(r[k] for r in rows)
        hasil.append((f"K{no} {k}", got == target, dict(sorted(got.items(), key=lambda p:int(p[0])))))
    asal = set(asli[0]) & set(KOLOM_BERSIH)
    kosong = {k: sum(r[k] == "" for r in rows) for k in KOLOM_BERSIH}
    target = {k: sum(r[k] == "" for r in asli) if k in asal else 0 for k in KOLOM_BERSIH}
    hasil.append(("K7 kosong", kosong == target, kosong))
    korban = [int(r["fatality_count"]) for r in rows if r["fatality_count"]]
    cedera = sum(bool(r["injury_count"]) for r in rows)
    hasil.append(("K8 korban dan cedera", len(korban)==9648 and sum(korban)==31061 and cedera==5359, (len(korban), sum(korban), cedera)))
    hasil.append(("K9 sintetis", all(r["is_synthetic"]=="false" and r["source_event_id"]==r["event_id"] for r in rows), len(rows)))
    beda = [(r["event_id"], k) for r in rows for k in TEKS if r[k] != acuan[r["event_id"]][k]]
    multi = {r["event_id"] for r in rows if any("\n" in r[k] or "\r" in r[k] for k in TEKS)}
    hasil.append(("K10 teks dan multiline", not beda and multi=={"955","4713","7148","10276","10568","10799","10979"}, (beda[:5], sorted(multi))))
    return hasil


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--keluaran", type=Path, default=ROOT / "data/generated/s1.csv")
    p.add_argument("--log", type=Path)
    p.add_argument("--muat-ulang", action="store_true")
    a=p.parse_args()
    log = a.log.resolve() if a.log else None
    results = (ROOT / "results").resolve()
    if any(results == x or results in x.parents for x in [a.keluaran.resolve()] + ([log] if log else [])):
        p.error("Keluaran T1 dan log tidak boleh di results")
    def cetak(teks):
        print(teks, flush=True)
        if log:
            with log.open("a",encoding="utf-8") as f: f.write(teks+"\n")
    if log:
        log.parent.mkdir(parents=True,exist_ok=True)
        # Hash berkas kode melengkapi komit ketika perubahan belum dikomit.
        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, tugas Data Collection Engineer")
        g=subprocess.run(["git","rev-parse","HEAD"],cwd=ROOT,capture_output=True,text=True) if __import__('shutil').which('git') else None
        cetak("# Komit " + (g.stdout.strip() if g and g.returncode==0 else "lihat kepala log pengujian host"))
        cetak("# Perintah " + " ".join(sys.argv))
        for name in ["common/baca_csv.py","scripts/bersihkan.py"]:
            cetak("# SHA256 "+name+" "+hashlib.sha256((ROOT/name).read_bytes()).hexdigest())
    if a.keluaran.exists() and not a.muat_ulang:
        cetak("[ GAGAL ] Keluaran sudah ada, gunakan --muat-ulang")
        return 2
    spark=None
    try:
        from common.config import RAW_CSV
        from common.spark import buat_spark
        from common.baca_csv import baca_csv_mentah, bersihkan, tulis_csv_bersih
        spark=buat_spark("T1-cleaning",delta=False)
        df=bersihkan(baca_csv_mentah(spark,RAW_CSV))
        a.keluaran.parent.mkdir(parents=True,exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="t1_",dir=a.keluaran.parent) as tmp:
            folder=Path(tmp)/"csv"
            tulis_csv_bersih(df,str(folder.resolve()))
            parts=list(folder.glob("part-*.csv"))
            if len(parts)!=1: raise ValueError("Harus ada satu part CSV")
            hasil=periksa_csv(parts[0],ROOT/"data/raw/Global_Landslide_Catalog_Export_rows.csv")
            for nama,ok,isi in hasil: cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {isi}")
            if not all(x[1] for x in hasil):
                cetak("KESIMPULAN T1: GAGAL")
                return 1
            parts[0].replace(a.keluaran)
        cetak("KESIMPULAN T1: LULUS")
        return 0
    except Exception as e:
        cetak("[ GAGAL ] "+str(e))
        cetak("KESIMPULAN T1: GAGAL")
        return 1
    finally:
        if spark: spark.stop()


if __name__=="__main__":
    sys.exit(main())
