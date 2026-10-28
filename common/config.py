"""Konstanta kontrak bersama (dipegang Project Lead).

Isinya hanya nama jalur dan nama kunci yang harus sama di semua skrip. Tidak ada logika.
Perubahan di sini harus lewat pull request yang ditinjau semua pemilik peran,
dan harus dicatat di docs/keputusan.md.
"""
import os

HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:8020")

NAMA_CSV = "Global_Landslide_Catalog_Export_rows.csv"
RAW_CSV = os.getenv("RAW_CSV", f"{HDFS_URI}/glc/raw/{NAMA_CSV}")
DELTA_V0 = os.getenv("DELTA_V0", f"{HDFS_URI}/glc/delta/glc")
PARQUET_RAW = os.getenv("PARQUET_RAW", f"{HDFS_URI}/glc/parquet/glc_raw")

# Folder ekspor di dalam container. Di komputer: ./exports
EXPORT_DIR = os.getenv("EXPORT_DIR", "/app/exports")
EXPORT_DELTA = os.path.join(EXPORT_DIR, "delta")
EXPORT_PARQUET = os.path.join(EXPORT_DIR, "parquet")
EXPORT_REDIS = os.path.join(EXPORT_DIR, "redis", "glc_redis.csv")

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
PREFIX_EVENT = "glc:v0:event"
KUNCI_ZSET_KORBAN = "glc:v0:z:fatality"
KUNCI_VERSI = "glc:current"
