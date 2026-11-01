#!/usr/bin/env python3
"""Baca Parquet baseline lalu ekspor 31 kolom asli ke CSV (Performance Analyst, hari 3).

Masukan : PARQUET_RAW (common/config.py), hasil parquet/muat_raw.py.
Keluaran: EXPORT_PARQUET (exports/parquet/part-*.csv), satu berkas karena coalesce(1).

Tidak ada perubahan isi sel. Kolom `tahun` (kolom partisi) dibuang saat ekspor oleh
common.baca_csv.tulis_csv_ekspor, sesuai D3. Tidak ada angka latensi yang disimpan.

Dijalankan dari akar repo di container spark:
    docker compose exec spark python parquet/baca_keluar.py
"""
import argparse
import sys
from functools import reduce

from pyspark.sql import functions as F

from common.baca_csv import tulis_csv_ekspor
from common.config import EXPORT_PARQUET, PARQUET_RAW
from common.kolom import JUMLAH_RECORD_DIHARAPKAN, KOLOM_ASLI, KOLOM_ID, KOLOM_TAHUN
from common.spark import buat_spark

MULTILINE_DIHARAPKAN = 7


def main() -> int:
    p = argparse.ArgumentParser(description="Ekspor Parquet baseline ke CSV (31 kolom asli)")
    p.add_argument("--masukan", default=PARQUET_RAW, help="Jalur Parquet (bawaan PARQUET_RAW)")
    p.add_argument("--keluaran", default=EXPORT_PARQUET, help="Folder ekspor (bawaan EXPORT_PARQUET)")
    a = p.parse_args()

    spark = buat_spark("parquet_baca_keluar", delta=False)
    df = spark.read.parquet(a.masukan)

    # Pemeriksaan sebelum menulis: gagal keras, bukan diperbaiki diam-diam
    jumlah = df.count()
    hilang = [k for k in KOLOM_ASLI if k not in df.columns]
    ekstra = [k for k in df.columns if k not in KOLOM_ASLI and k != KOLOM_TAHUN]
    ada_multiline = reduce(
        lambda x, y: x | y,
        [F.coalesce(F.col(k).contains("\n"), F.lit(False)) for k in KOLOM_ASLI],
    )
    id_multiline = sorted((r[0] for r in df.filter(ada_multiline).select(KOLOM_ID).collect()), key=int)

    print("=" * 60)
    print(f"Masukan          : {a.masukan}")
    print(f"Jumlah baris     : {jumlah} (diharapkan {JUMLAH_RECORD_DIHARAPKAN})")
    print(f"Kolom hilang     : {hilang or 'tidak ada'}")
    print(f"Kolom tak dikenal: {ekstra or 'tidak ada'}")
    print(f"Record multiline : {len(id_multiline)} (diharapkan {MULTILINE_DIHARAPKAN}) {id_multiline}")
    print("=" * 60)

    if jumlah != JUMLAH_RECORD_DIHARAPKAN or hilang or ekstra or len(id_multiline) != MULTILINE_DIHARAPKAN:
        print("[ GAGAL ] Pemeriksaan sebelum ekspor tidak lulus. CSV tidak ditulis.", file=sys.stderr)
        spark.stop()
        return 1

    tujuan = a.keluaran if "://" in a.keluaran else f"file://{a.keluaran}"
    tulis_csv_ekspor(df, tujuan)
    print(f"[ LULUS ] Ekspor 31 kolom asli ditulis ke: {a.keluaran}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
