"""Muat CSV mentah GLC dari HDFS menjadi Parquet Snappy berpartisi `tahun` (baseline, Performance Analyst).

Kontrak: docs/kontrak-teknis.md bagian 3 dan 4.
- Baca CSV hanya lewat common/baca_csv.py (opsi baca identik dengan Delta).
- 31 kolom asli tetap teks. Isi sel tidak diubah, tidak ada trim, tidak ada baris dibuang.
- Kolom `tahun` hanya untuk partisi (common.baca_csv.tambah_tahun).
- Tulis Parquet kompresi Snappy ke PARQUET_RAW, partisi `tahun`.
- Ada opsi muat ulang (--muat-ulang). Tanpa opsi itu, skrip berhenti kalau tujuan sudah ada.
- Tidak menulis apa pun ke results/ dan tidak mencatat angka latensi (aturan UTS).

Jalankan dari akar repositori di container spark (jangan dengan `python -m`, lihat D11):
    python parquet/muat_raw.py
    python parquet/muat_raw.py --muat-ulang

Kode keluar 0 kalau semua verifikasi lulus, 1 kalau ada yang gagal.
"""
import argparse
import sys
from functools import reduce

from pyspark.sql import functions as F

from common.baca_csv import baca_csv_mentah, tambah_tahun
from common.config import PARQUET_RAW, RAW_CSV
from common.kolom import (
    JUMLAH_ANGGOTA_ZSET_DIHARAPKAN,
    JUMLAH_RECORD_DIHARAPKAN,
    KOLOM_ASLI,
    KOLOM_ID,
    KOLOM_KORBAN,
    KOLOM_TAHUN,
)
from common.spark import buat_spark, hapus_jalur, jalur_ada

# Angka acuan dari docs/angka-acuan.md
JUMLAH_MULTILINE_DIHARAPKAN = 7
JUMLAH_PARTISI_DIHARAPKAN = 21


def baca_argumen():
    p = argparse.ArgumentParser(description="Muat CSV mentah GLC menjadi Parquet Snappy berpartisi tahun")
    p.add_argument(
        "--muat-ulang",
        action="store_true",
        help="Hapus folder Parquet yang sudah ada lalu tulis ulang dari CSV mentah",
    )
    return p.parse_args()


def tulis_parquet(spark):
    """Baca CSV mentah, tambah `tahun`, tulis Parquet Snappy berpartisi tahun."""
    df = tambah_tahun(baca_csv_mentah(spark, RAW_CSV))
    (
        df.write.format("parquet")
        .option("compression", "snappy")
        .partitionBy(KOLOM_TAHUN)
        .mode("errorifexists")
        .save(PARQUET_RAW)
    )


def verifikasi(spark):
    """Baca balik Parquet dan periksa angka acuan. Mengembalikan daftar (nama, lulus, keterangan)."""
    df = spark.read.parquet(PARQUET_RAW)
    hasil = []

    n = df.count()
    hasil.append(("Jumlah baris", n == JUMLAH_RECORD_DIHARAPKAN, f"diharapkan {JUMLAH_RECORD_DIHARAPKAN}, didapat {n}"))

    kolom_diharapkan = set(KOLOM_ASLI) | {KOLOM_TAHUN}
    kolom_ada = set(df.columns)
    ok_kolom = kolom_ada == kolom_diharapkan and len(df.columns) == len(KOLOM_ASLI) + 1
    ket_kolom = f"{len(df.columns)} kolom (31 asli + {KOLOM_TAHUN})"
    if not ok_kolom:
        ket_kolom = f"hilang {sorted(kolom_diharapkan - kolom_ada)}, ekstra {sorted(kolom_ada - kolom_diharapkan)}"
    hasil.append(("Kolom", ok_kolom, ket_kolom))

    if not ok_kolom:
        return hasil  # pemeriksaan di bawah bergantung pada kolom yang benar

    n_id = df.select(KOLOM_ID).distinct().count()
    hasil.append(("event_id unik", n_id == JUMLAH_RECORD_DIHARAPKAN, f"diharapkan {JUMLAH_RECORD_DIHARAPKAN}, didapat {n_id}"))

    n_tahun = df.select(KOLOM_TAHUN).distinct().count()
    hasil.append(("Jumlah partisi tahun", n_tahun == JUMLAH_PARTISI_DIHARAPKAN, f"diharapkan {JUMLAH_PARTISI_DIHARAPKAN}, didapat {n_tahun}"))

    n_tak_dikenal = df.filter(F.col(KOLOM_TAHUN).cast("string") == "tidak_diketahui").count()
    hasil.append(("Tahun tidak_diketahui", n_tak_dikenal == 0, f"diharapkan 0, didapat {n_tak_dikenal}"))

    punya_baris_baru = reduce(
        lambda a, b: a | b,
        [F.col(k).contains("\n") | F.col(k).contains("\r") for k in KOLOM_ASLI],
    )
    n_ml = df.filter(punya_baris_baru).count()
    hasil.append(("Record multiline", n_ml == JUMLAH_MULTILINE_DIHARAPKAN, f"diharapkan {JUMLAH_MULTILINE_DIHARAPKAN}, didapat {n_ml}"))

    terisi = F.col(KOLOM_KORBAN).isNotNull() & (F.col(KOLOM_KORBAN) != "")
    n_korban = df.filter(terisi).count()
    hasil.append((
        f"{KOLOM_KORBAN} terisi",
        n_korban == JUMLAH_ANGGOTA_ZSET_DIHARAPKAN,
        f"diharapkan {JUMLAH_ANGGOTA_ZSET_DIHARAPKAN}, didapat {n_korban}",
    ))
    return hasil


def jalankan(spark, muat_ulang):
    print(f"[*] Sumber CSV : {RAW_CSV}")
    print(f"[*] Tujuan     : {PARQUET_RAW}")

    if not jalur_ada(spark, RAW_CSV):
        print(f"[ GAGAL ] CSV mentah tidak ada di HDFS: {RAW_CSV}", file=sys.stderr)
        print("          Minta Data Collection Engineer menyalin CSV ke zona raw (hari 2).", file=sys.stderr)
        return 1

    if jalur_ada(spark, PARQUET_RAW):
        if not muat_ulang:
            print(f"[ GAGAL ] Tujuan sudah ada: {PARQUET_RAW}. Pakai --muat-ulang untuk menulis ulang.", file=sys.stderr)
            return 1
        print("[*] --muat-ulang: menghapus folder Parquet lama")
        hapus_jalur(spark, PARQUET_RAW)

    print("[*] Menulis Parquet (Snappy, partisi tahun) ...")
    tulis_parquet(spark)

    print("[*] Verifikasi baca balik")
    hasil = verifikasi(spark)
    print("=" * 70)
    for nama, ok, ket in hasil:
        print(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {ket}")
    print("=" * 70)
    lulus = all(ok for _, ok, _ in hasil)
    print(f"KESIMPULAN muat Parquet: {'LULUS' if lulus else 'GAGAL'}")
    return 0 if lulus else 1


def main():
    args = baca_argumen()
    # delta=False: Parquet biasa tidak butuh jar Delta. Konfigurasi Spark lain sama dengan Delta (common/spark.py).
    spark = buat_spark("glc-parquet-muat-raw", delta=False)
    try:
        kode = jalankan(spark, args.muat_ulang)
    finally:
        spark.stop()
    sys.exit(kode)


if __name__ == "__main__":
    main()