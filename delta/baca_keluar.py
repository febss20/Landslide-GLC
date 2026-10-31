"""Baca Delta versionAsOf 0, tampilkan riwayatnya, lalu ekspor 31 kolom asli ke CSV (Storage Engineer B).

Jalankan dari akar repositori:
    docker compose exec -T spark python delta/baca_keluar.py

Hasil: exports/delta/part-*.csv (satu berkas, tanpa kolom `tahun`). Opsi tulis datang dari common/baca_csv.py
supaya sama dengan aturan baca. Pembuktian sama-persis dilakukan benchmark/cek_roundtrip.py, bukan skrip ini.
"""
import glob
import os
import sys

from common.baca_csv import tulis_csv_ekspor
from common.config import DELTA_V0, EXPORT_DELTA
from common.kolom import JUMLAH_RECORD_DIHARAPKAN

NAMA_CSV_SUMBER = "data/raw/Global_Landslide_Catalog_Export_rows.csv"


def tampilkan_riwayat(spark, jalur: str) -> None:
    print(f"DESCRIBE HISTORY {jalur}")
    (spark.sql(f"DESCRIBE HISTORY delta.`{jalur}`")
        .select("version", "timestamp", "operation", "operationMetrics")
        .orderBy("version")
        .show(truncate=False))


def main() -> int:
    from common.spark import buat_spark

    spark = buat_spark("baca_keluar_delta")
    try:
        tampilkan_riwayat(spark, DELTA_V0)

        tabel = spark.read.format("delta").option("versionAsOf", 0).load(DELTA_V0)
        jumlah = tabel.count()
        print(f"versionAsOf 0: {jumlah} baris (diharapkan {JUMLAH_RECORD_DIHARAPKAN})")
        if jumlah != JUMLAH_RECORD_DIHARAPKAN:
            print("GAGAL: jumlah baris tidak sama dengan acuan. Ekspor dibatalkan.")
            return 1

        # file:// eksplisit: ekspor ke disk lokal container (folder ./exports di komputer), bukan ke HDFS.
        tujuan = f"file://{EXPORT_DELTA}"
        print(f"Mengekspor ke {tujuan}")
        tulis_csv_ekspor(tabel, tujuan)
    finally:
        spark.stop()

    bagian = sorted(glob.glob(os.path.join(EXPORT_DELTA, "part-*.csv")))
    if len(bagian) != 1:
        print(f"GAGAL: diharapkan tepat satu part-*.csv, ditemukan {len(bagian)} di {EXPORT_DELTA}")
        return 1
    ukuran = os.path.getsize(bagian[0])
    print(f"Ekspor selesai: {bagian[0]} ({ukuran} byte)")
    print("Langkah berikut, pembuktian round-trip:")
    print(f"  python benchmark/cek_roundtrip.py --sumber {NAMA_CSV_SUMBER} --ekspor exports/delta --nama delta")
    return 0


if __name__ == "__main__":
    sys.exit(main())
