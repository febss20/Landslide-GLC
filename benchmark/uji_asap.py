#!/usr/bin/env python3
"""Uji asap baca (hari 4, Performance Analyst).

Memeriksa KEBENARAN jawaban, bukan kecepatan. Tidak ada waktu yang dicatat dan tidak ada berkas ke results/.

Dua pertanyaan diajukan ke tiga storage (Delta versionAsOf 0, Parquet baseline, Redis):
  1. Lookup satu event_id: 31 kolom harus sama di ketiganya (kosong = NULL = field tidak ada).
  2. 10 skor fatality_count teratas: urutan skor harus sama, dan id di atas batas skor harus sama.
     Id pada skor batas yang seri boleh berbeda urutan antar-storage (Redis mengurutkan seri secara leksikografis),
     asalkan tiap id memang bagian dari kelompok seri itu.

Jalankan dari akar repositori di container spark (jangan dengan `python -m`, lihat D11):
    python benchmark/uji_asap.py
    python benchmark/uji_asap.py --event-id 955 4924 236 --log docs/bukti/uji_asap.log

Kode keluar 0 kalau semua pemeriksaan lulus, 1 kalau ada yang gagal atau storage tidak terbaca, 2 kalau argumen salah.
"""
import argparse
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from common.config import (  # noqa: E402
    DELTA_V0,
    KUNCI_VERSI,
    KUNCI_ZSET_KORBAN,
    PARQUET_RAW,
    PREFIX_EVENT,
    REDIS_HOST,
    REDIS_PORT,
)
from common.kolom import JUMLAH_ANGGOTA_ZSET_DIHARAPKAN, KOLOM_ASLI, KOLOM_ID, KOLOM_KORBAN  # noqa: E402

# 4924 = korban terbanyak, 955 dan 10979 = record multiline, 236 = tanpa fatality_count (lihat docs/angka-acuan.md dan redis/kunci.md)
ID_BAWAAN = ["4924", "955", "10979", "236"]
JUMLAH_TOP = 10


# ---------------------------------------------------------------- fungsi murni (diuji di tests/test_uji_asap.py)

def normalisasi(rec) -> dict:
    """31 kolom asli berurutan. NULL menjadi string kosong. Isi lain tidak diubah (tanpa strip)."""
    return {k: ("" if rec.get(k) is None else str(rec[k])) for k in KOLOM_ASLI}


def kolom_beda(a: dict, b: dict) -> list:
    return [k for k in KOLOM_ASLI if a[k] != b[k]]


def bandingkan_lookup(event_id: str, hasil: dict):
    """hasil: nama storage -> record ternormalisasi, atau None bila tidak ditemukan. Mengembalikan (lulus, keterangan)."""
    hilang = [n for n, r in hasil.items() if r is None]
    if hilang:
        return False, f"event_id {event_id} tidak ditemukan di: {', '.join(hilang)}"
    nama_acuan = next(iter(hasil))
    acuan = hasil[nama_acuan]
    masalah = []
    for nama, rec in hasil.items():
        if nama == nama_acuan:
            continue
        beda = kolom_beda(acuan, rec)
        if beda:
            masalah.append(f"{nama} berbeda dari {nama_acuan} pada kolom {beda}")
    if masalah:
        return False, "; ".join(masalah)
    terisi = sum(1 for v in acuan.values() if v != "")
    return True, f"31 kolom sama di {len(hasil)} storage ({terisi} terisi, {len(KOLOM_ASLI) - terisi} kosong)"


def bandingkan_top(hasil: dict, kelompok_seri_batas: set, jumlah: int = JUMLAH_TOP):
    """hasil: nama -> daftar (event_id, skor) urut menurun. kelompok_seri_batas: semua id bersama skor batas (dari Delta)."""
    nama_acuan = next(iter(hasil))
    skor_acuan = [s for _, s in hasil[nama_acuan]]
    masalah = []
    for nama, daftar in hasil.items():
        if len(daftar) != jumlah:
            masalah.append(f"{nama} mengembalikan {len(daftar)} baris, diharapkan {jumlah}")
    if masalah:
        return False, "; ".join(masalah)
    for nama, daftar in hasil.items():
        skor = [s for _, s in daftar]
        if skor != skor_acuan:
            masalah.append(f"skor {nama} {skor} berbeda dari {nama_acuan} {skor_acuan}")
    if masalah:
        return False, "; ".join(masalah)
    batas = skor_acuan[-1]
    id_atas_acuan = {i for i, s in hasil[nama_acuan] if s > batas}
    for nama, daftar in hasil.items():
        id_atas = {i for i, s in daftar if s > batas}
        if id_atas != id_atas_acuan:
            masalah.append(f"id di atas batas {batas:g} pada {nama} berbeda dari {nama_acuan}")
        id_seri = {i for i, s in daftar if s == batas}
        luar = sorted(id_seri - kelompok_seri_batas)
        if luar:
            masalah.append(f"{nama} memuat id {luar} yang bukan anggota kelompok skor {batas:g}")
    if masalah:
        return False, "; ".join(masalah)
    n_seri = sum(1 for _, s in hasil[nama_acuan] if s == batas)
    catatan = f", {n_seri} id seri di batas {batas:g}" if n_seri > 1 else ""
    return True, f"skor teratas {skor_acuan[0]:g} sampai {batas:g} sama di {len(hasil)} storage{catatan}"


def jalur_log_aman(jalur: str) -> bool:
    """Log tidak boleh ditulis ke results/ (aturan UTS: folder itu hanya untuk angka resmi UAS)."""
    bagian = os.path.normpath(os.path.abspath(jalur)).replace("\\", "/").split("/")
    return "results" not in bagian


# ---------------------------------------------------------------- akses storage

def lookup_spark(df, event_id: str):
    from pyspark.sql import functions as F

    baris = df.where(F.col(KOLOM_ID) == event_id).select(*KOLOM_ASLI).collect()
    if not baris:
        return None
    if len(baris) > 1:
        raise ValueError(f"event_id {event_id} muncul {len(baris)} kali")
    return normalisasi(baris[0].asDict())


def lookup_redis(r, event_id: str):
    isi = r.hgetall(f"{PREFIX_EVENT}:{event_id}")
    return normalisasi(isi) if isi else None


def hitung_korban_spark(df):
    """(jumlah fatality_count terisi, jumlah yang bisa menjadi angka). Keduanya harus sama dan 9.648."""
    from pyspark.sql import functions as F

    terisi = df.where(F.col(KOLOM_KORBAN).isNotNull() & (F.col(KOLOM_KORBAN) != "")).count()
    angka = df.where(F.col(KOLOM_KORBAN).cast("double").isNotNull()).count()
    return terisi, angka


def top_spark(df, jumlah: int):
    """Top-N skor dari fatality_count (dikonversi ke angka hanya untuk peringkat, sama seperti skor Redis, D7).
    Mengembalikan (daftar (id, skor), semua id yang skornya sama dengan skor batas)."""
    from pyspark.sql import functions as F

    d = df.select(F.col(KOLOM_ID).alias("eid"), F.col(KOLOM_KORBAN).cast("double").alias("skor")).where(F.col("skor").isNotNull())
    baris = d.orderBy(F.col("skor").desc(), F.col("eid")).limit(jumlah).collect()
    daftar = [(b["eid"], float(b["skor"])) for b in baris]
    batas = daftar[-1][1]
    seri = {b["eid"] for b in d.where(F.col("skor") == batas).collect()}
    return daftar, seri


def top_redis(r, jumlah: int):
    return [(i, float(s)) for i, s in r.zrevrange(KUNCI_ZSET_KORBAN, 0, jumlah - 1, withscores=True)]


# ---------------------------------------------------------------- pelaporan

class Pelapor:
    def __init__(self):
        self.baris = []
        self.hasil = []

    def cetak(self, teks=""):
        print(teks)
        self.baris.append(teks)

    def periksa(self, nama: str, lulus: bool, ket: str):
        self.hasil.append(lulus)
        self.cetak(f"[ {'LULUS' if lulus else 'GAGAL'} ] {nama}")
        self.cetak(f"           {ket}")

    def semua_lulus(self) -> bool:
        return bool(self.hasil) and all(self.hasil)


def main() -> int:
    p = argparse.ArgumentParser(description="Uji asap baca: lookup event_id dan 10 skor korban jiwa teratas di tiga storage")
    p.add_argument("--event-id", nargs="+", default=ID_BAWAAN, help=f"event_id yang di-lookup (bawaan {' '.join(ID_BAWAAN)})")
    p.add_argument("--log", help="Salin keluaran ke berkas UTF-8 ini (mis. docs/bukti/uji_asap.log). Tidak boleh di results/")
    a = p.parse_args()
    if a.log and not jalur_log_aman(a.log):
        print("[ GAGAL ] Log tidak boleh ditulis ke results/ (aturan UTS). Pakai docs/bukti/.", file=sys.stderr)
        return 2

    import redis

    from common.spark import buat_spark, jalur_ada

    lap = Pelapor()
    lap.cetak("# Uji asap baca: kebenaran jawaban, tanpa catatan waktu")
    lap.cetak(f"[*] Delta   : {DELTA_V0} (versionAsOf 0)")
    lap.cetak(f"[*] Parquet : {PARQUET_RAW}")
    lap.cetak(f"[*] Redis   : {REDIS_HOST}:{REDIS_PORT}")

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    try:
        r.ping()
    except redis.exceptions.RedisError as e:
        print(f"[ GAGAL ] Redis tidak terjangkau: {e}", file=sys.stderr)
        return 1

    spark = buat_spark("uji_asap", delta=True)
    try:
        for nama, jalur in (("Delta", DELTA_V0), ("Parquet", PARQUET_RAW)):
            if not jalur_ada(spark, jalur):
                print(f"[ GAGAL ] {nama} tidak ada di HDFS: {jalur}. Muat dulu lewat skrip muat_raw.py.", file=sys.stderr)
                return 1
        df_delta = spark.read.format("delta").option("versionAsOf", 0).load(DELTA_V0)
        df_parquet = spark.read.parquet(PARQUET_RAW)

        lap.cetak("=" * 70)
        lap.cetak("A. Kesiapan sumber")
        for nama, df in (("Delta", df_delta), ("Parquet", df_parquet)):
            terisi, angka = hitung_korban_spark(df)
            ok = terisi == angka == JUMLAH_ANGGOTA_ZSET_DIHARAPKAN
            lap.periksa(f"{nama}: fatality_count terisi dan bisa menjadi angka", ok,
                        f"terisi {terisi}, bisa jadi angka {angka}, diharapkan {JUMLAH_ANGGOTA_ZSET_DIHARAPKAN}")
        zcard = r.zcard(KUNCI_ZSET_KORBAN)
        lap.periksa("Redis: anggota sorted set", zcard == JUMLAH_ANGGOTA_ZSET_DIHARAPKAN,
                    f"diharapkan {JUMLAH_ANGGOTA_ZSET_DIHARAPKAN}, didapat {zcard}")
        versi = r.get(KUNCI_VERSI)
        lap.periksa(f"Redis: {KUNCI_VERSI} = 0 (dimuat dari Delta v0)", versi == "0", f"nilai terbaca: {versi!r}")

        lap.cetak("=" * 70)
        lap.cetak("B. Lookup event_id (31 kolom, kosong = NULL = field tidak ada)")
        for eid in a.event_id:
            try:
                hasil = {"Delta": lookup_spark(df_delta, eid), "Parquet": lookup_spark(df_parquet, eid), "Redis": lookup_redis(r, eid)}
                ok, ket = bandingkan_lookup(eid, hasil)
            except ValueError as e:
                ok, ket = False, str(e)
            lap.periksa(f"Lookup event_id {eid}", ok, ket)

        lap.cetak("=" * 70)
        lap.cetak(f"C. {JUMLAH_TOP} skor fatality_count teratas")
        top_d, seri = top_spark(df_delta, JUMLAH_TOP)
        top_p, _ = top_spark(df_parquet, JUMLAH_TOP)
        top_r = top_redis(r, JUMLAH_TOP)
        ok, ket = bandingkan_top({"Delta": top_d, "Parquet": top_p, "Redis": top_r}, seri)
        lap.periksa(f"Top {JUMLAH_TOP} korban jiwa", ok, ket)
        lap.cetak("           Peringkat (dari Redis): " + ", ".join(f"{i}={s:g}" for i, s in top_r))
    except Exception as e:  # storage tidak terbaca = gagal, bukan lulus
        print(f"[ GAGAL ] Uji berhenti karena galat: {type(e).__name__}: {e}", file=sys.stderr)
        return 1
    finally:
        spark.stop()

    lulus = lap.semua_lulus()
    lap.cetak("=" * 70)
    lap.cetak(f"KESIMPULAN uji asap: {'LULUS' if lulus else 'GAGAL'}")
    if a.log:
        os.makedirs(os.path.dirname(os.path.abspath(a.log)), exist_ok=True)
        with open(a.log, "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join(lap.baris) + "\n")
        print(f"[*] Log: {a.log}")
    return 0 if lulus else 1


if __name__ == "__main__":
    sys.exit(main())
