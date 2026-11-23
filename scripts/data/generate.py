"""Generator skenario UAS dari S1 bersih, sesuai D16, D30, dan D32."""
import argparse
import csv
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import random
from pathlib import Path
import shutil
import sys
import tempfile

ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT_DIR))
from common.kolom import KOLOM_BERSIH, FAKTOR_SKENARIO
from scripts.data.periksa_skenario import baca_sumber, periksa, cetak_hasil, sha256, Log

BASIS_ID_DEFAULT = 1_000_000
KISI = Decimal("0.00001")


def pergeseran_koordinat(nilai_str,batas_derajat,rng,jenis):
    asal=Decimal(nilai_str)
    batas=Decimal(str(batas_derajat))
    if jenis not in ("lat","lon") or not asal.is_finite():
        raise ValueError("Koordinat atau jenis tidak valid")
    # Pertahankan satu undian dan perhitungan float prototipe.
    mentah=float(asal)+rng.uniform(-batas_derajat,batas_derajat)
    unwrapped=mentah
    if jenis=="lat":
        mentah=max(-90.0,min(90.0,mentah))
    elif mentah>180: mentah-=360
    elif mentah < -180: mentah+=360
    hasil=Decimal(f"{mentah:.5f}")
    # Periksa pada interval sebelum pembungkusan agar ujung antimeridian aman.
    offset=Decimal(360) if jenis=="lon" and unwrapped>180 else Decimal(-360) if jenis=="lon" and unwrapped < -180 else Decimal(0)
    u=hasil+offset
    lo,hi=asal-batas,asal+batas
    if jenis=="lat": lo,hi=max(lo,Decimal(-90)),min(hi,Decimal(90))
    lo=lo.quantize(KISI,rounding=ROUND_CEILING)
    hi=hi.quantize(KISI,rounding=ROUND_FLOOR)
    u=min(hi,max(lo,u))
    if jenis=="lon":
        if u>180: u-=360
        elif u < -180: u+=360
    return f"{u:.5f}"


def pergeseran_tanggal(tanggal_str,rng):
    bulan=rng.randint(1,12)
    hari=rng.randint(1,28)
    return f"{tanggal_str[:4]}-{bulan:02d}-{hari:02d} {tanggal_str[11:]}"


def id_salinan(eid,k):
    return eid+k*BASIS_ID_DEFAULT


def generate_dataset(jalur_sumber,jalur_luaran,faktor,seed,jumlah=11033):
    sumber,tujuan=Path(jalur_sumber),Path(jalur_luaran)
    if sumber.resolve()==tujuan.resolve(): raise ValueError("Sumber tidak boleh ditimpa")
    if faktor not in (10,50,100): raise ValueError("Faktor harus 10, 50, atau 100")
    rows=baca_sumber(sumber,jumlah)
    with sumber.open("rb") as f:
        f.seek(-1,2)
        if f.read(1)!=b"\n": raise ValueError("Sumber harus berakhir LF")
    rng=random.Random(seed)
    tujuan.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="t2_",dir=tujuan.parent) as tmp:
        antara=Path(tmp)/"hasil.csv"
        shutil.copyfile(sumber,antara)
        with antara.open("a",encoding="utf-8",newline="") as f:
            writer=csv.DictWriter(f,fieldnames=KOLOM_BERSIH,lineterminator="\n")
            for k in range(1,faktor):
                for asal in rows:
                    r=dict(asal)
                    r["event_id"]=str(id_salinan(int(asal["event_id"]),k))
                    r["source_event_id"]=asal["event_id"]
                    r["is_synthetic"]="true"
                    r["latitude"]=pergeseran_koordinat(asal["latitude"],0.5,rng,"lat")
                    r["longitude"]=pergeseran_koordinat(asal["longitude"],0.5,rng,"lon")
                    r["event_date"]=pergeseran_tanggal(asal["event_date"],rng)
                    r["bulan"]=str(int(r["event_date"][5:7]))
                    writer.writerow(r)
        hasil,contoh=periksa(antara,sumber,faktor,jumlah)
        if not cetak_hasil(hasil,contoh): raise ValueError("Keluaran gagal diverifikasi")
        ukuran=antara.stat().st_size
        digest=sha256(antara)
        antara.replace(tujuan)
    print("Ukuran byte",ukuran)
    print("SHA256",digest)
    return {"ukuran_byte":ukuran,"sha256":digest}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--skenario",choices=["s2","s3","s4"],required=True)
    p.add_argument("--seed",type=int,default=42)
    p.add_argument("--sumber",type=Path,default=ROOT_DIR/"data/generated/s1.csv")
    p.add_argument("--output",type=Path)
    p.add_argument("--log",type=Path)
    p.add_argument("--muat-ulang",action="store_true")
    a=p.parse_args()
    output=a.output or ROOT_DIR/"data/generated"/(a.skenario+".csv")
    results=(ROOT_DIR/"results").resolve()
    if output.resolve()==results or results in output.resolve().parents: p.error("CSV skenario tidak boleh di results")
    with Log(a.log):
        if output.exists() and not a.muat_ulang:
            print("[ GAGAL ] Keluaran sudah ada, gunakan --muat-ulang")
            return 2
        try:
            generate_dataset(a.sumber,output,FAKTOR_SKENARIO[a.skenario],a.seed)
            return 0
        except (OSError, ValueError, ArithmeticError) as e:
            print("[ GAGAL ]",e)
            print("KESIMPULAN generator: GAGAL")
            return 1


if __name__=="__main__":
    sys.exit(main())
