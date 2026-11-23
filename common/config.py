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

# D30 U3 dan U14. Nilai lingkungan dapat diganti tanpa mengubah jalur UTS.
from pathlib import Path, PurePosixPath

UAS_ROOT = os.getenv("UAS_ROOT", "/glc/uas").rstrip("/")
AGREGAT_ROOT = os.getenv("AGREGAT_ROOT", "/glc/agregat").rstrip("/")
REDIS_DB_UAS = int(os.getenv("REDIS_DB_UAS", "1"))
RESULTS_DIR = Path(__file__).resolve().parents[1] / "results"


def jalur_skenario(n, bagian):
    """Susun URI skenario, menolak jalur yang keluar dari akar UAS."""
    from common.kolom import FAKTOR_SKENARIO
    skenario = str(n)
    if not skenario.startswith("s"):
        skenario = "s" + skenario
    if skenario not in FAKTOR_SKENARIO:
        raise ValueError("Skenario harus s1 sampai s4")
    jalur = PurePosixPath(bagian)
    if not bagian or jalur.is_absolute() or ".." in jalur.parts or "\\" in bagian or ":" in bagian:
        raise ValueError("Bagian harus jalur relatif di dalam skenario")
    return f"{HDFS_URI.rstrip('/')}/{UAS_ROOT.lstrip('/')}/{skenario}/{jalur}"
