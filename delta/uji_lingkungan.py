"""Uji lingkungan Delta hari 1 (Storage Engineer B): tulis dan baca satu tabel Delta kecil di HDFS.

Tabel uji ditulis ke /glc/uji/delta_kecil, jauh dari jalur kontrak (DELTA_V0), lalu dihapus di akhir.
Jalankan: docker compose exec spark python delta/uji_lingkungan.py
"""
import sys
from importlib.metadata import version

from common.config import HDFS_URI
from common.spark import buat_spark, hapus_jalur, jalur_ada

JALUR_UJI = f"{HDFS_URI}/glc/uji/delta_kecil"
KOLOM = ["event_id", "negara", "fatality_count"]
BARIS_AWAL = [("1", "Nepal", "5000"), ("2", "India", None), ("3", "Peru", "12")]
BARIS_TAMBAHAN = [("4", "Chile", "7")]


def replikasi_berkas(spark, uri):
    fs = spark._jvm.org.apache.hadoop.fs.Path(uri).getFileSystem(spark._jsc.hadoopConfiguration())
    iterator = fs.listFiles(spark._jvm.org.apache.hadoop.fs.Path(uri), True)
    hasil = []
    while iterator.hasNext():
        status = iterator.next()
        hasil.append(status.getReplication())
    return hasil


def versi_riwayat(spark):
    riwayat = spark.sql(f"DESCRIBE HISTORY delta.`{JALUR_UJI}`").select("version", "operation").collect()
    return sorted((int(baris["version"]), baris["operation"]) for baris in riwayat)


def baris_tabel(df):
    return sorted(tuple(baris) for baris in df.collect())


def main() -> int:
    spark = buat_spark("uji_lingkungan_delta")
    gagal = []

    def periksa(nama, lulus, rincian=""):
        print(f"[ {'LULUS' if lulus else 'GAGAL'} ] {nama}" + (f" ({rincian})" if rincian else ""))
        if not lulus:
            gagal.append(nama)

    try:
        print(f"PySpark {spark.version}, delta-spark {version('delta-spark')}, Java {spark._jvm.System.getProperty('java.version')}")
        print(f"Tabel uji: {JALUR_UJI}")
        hapus_jalur(spark, JALUR_UJI)

        awal = spark.createDataFrame(BARIS_AWAL, KOLOM)
        awal.write.format("delta").mode("errorifexists").save(JALUR_UJI)
        dibaca = baris_tabel(spark.read.format("delta").load(JALUR_UJI))
        periksa("Tulis lalu baca tabel Delta di HDFS", dibaca == sorted(BARIS_AWAL), f"{len(dibaca)} baris")
        periksa("Folder _delta_log ada", jalur_ada(spark, f"{JALUR_UJI}/_delta_log"))
        periksa("Riwayat satu commit WRITE", versi_riwayat(spark) == [(0, "WRITE")], str(versi_riwayat(spark)))

        spark.createDataFrame(BARIS_TAMBAHAN, KOLOM).write.format("delta").mode("append").save(JALUR_UJI)
        periksa("Commit kedua tercatat", [v for v, _ in versi_riwayat(spark)] == [0, 1])
        lama = baris_tabel(spark.read.format("delta").option("versionAsOf", 0).load(JALUR_UJI))
        baru = baris_tabel(spark.read.format("delta").load(JALUR_UJI))
        periksa("versionAsOf 0 tetap 3 baris asli", lama == sorted(BARIS_AWAL), f"{len(lama)} baris")
        periksa("Versi terbaru 4 baris", len(baru) == len(BARIS_AWAL) + len(BARIS_TAMBAHAN), f"{len(baru)} baris")

        faktor = replikasi_berkas(spark, JALUR_UJI)
        periksa("Semua berkas tabel berreplikasi 1", len(faktor) > 0 and set(faktor) == {1}, f"{len(faktor)} berkas, faktor {sorted(set(faktor))}")
    finally:
        hapus_jalur(spark, JALUR_UJI)
        periksa("Tabel uji dihapus kembali", not jalur_ada(spark, JALUR_UJI))
        spark.stop()

    print(f"HASIL: {'LULUS' if not gagal else 'GAGAL (' + ', '.join(gagal) + ')'}")
    return 0 if not gagal else 1


if __name__ == "__main__":
    sys.exit(main())
