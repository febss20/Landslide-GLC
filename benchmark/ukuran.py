#!/usr/bin/env python3
"""Ukur ukuran tabel di HDFS (Delta, Parquet) dan memori Redis (Performance Analyst, kartu U1).

Rujukan: rencana-implementasi-uas bagian 2.3, 2.4, 2.5 dan kartu U1.

Yang dicatat ke results/ukuran.csv (hanya dengan --catat):
  waktu_utc,skenario,storage,tahap,byte_data,byte_log,byte_total,jumlah_file,jumlah_kunci,byte_csv_sumber,rasio_csv
- Delta dan Parquet: ukuran logis (tanpa replikasi, D25) lewat Hadoop getContentSummary.
    byte_total = seluruh isi folder tabel, byte_log = isi _delta_log (0 untuk Parquet),
    byte_data = byte_total dikurangi byte_log, jumlah_file = file di luar _delta_log.
- Redis: byte_total = used_memory seluruh instance, jumlah_kunci = DBSIZE database UAS (database 1).
- byte_csv_sumber = ukuran /glc/uas/s{n}/csv/data.csv, rasio_csv = byte_total / byte_csv_sumber.
- tahap: v0, r1 sampai r5. Untuk Redis hanya v0 dan r5 (r5 berarti versi 5 dimuat).

Peringatan Redis: used_memory adalah memori SELURUH instance. Kunci UTS di database 0 ikut terhitung.
Skrip mencetak jumlah kunci database 0 (hanya dibaca, tidak diubah) agar bisa dicatat di laporan.

Jalankan dari akar repositori di container spark (jangan dengan python -m, lihat D11):
    python benchmark/ukuran.py --skenario s1 --storage delta --tahap v0
    python benchmark/ukuran.py --skenario s1 --storage parquet --tahap v0 --catat --log docs/bukti/uas/U1_s1_parquet_v0.log
    python benchmark/ukuran.py --skenario s4 --storage redis --tahap v0 --catat

Hasil benar: semua baris [ LULUS ], KESIMPULAN ukuran: LULUS, kode keluar 0.
Kode keluar 1 bila ada pemeriksaan gagal, 2 bila ditolak (argumen salah atau konstanta kartu T0 belum ada).
Tanpa --catat tidak ada yang ditulis ke results/.
"""
import argparse
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from benchmark.catat import tambah_baris  # noqa: E402
from benchmark.umum import KonfigurasiBelumSiap, Pelapor, ambil, jalur_log_aman, kepala_log  # noqa: E402

TAHAP_HDFS = ("v0", "r1", "r2", "r3", "r4", "r5")
TAHAP_REDIS = ("v0", "r5")


# ---------------------------------------------------------------- fungsi murni (diuji di tests/test_ukuran.py)

def hitung_rasio(byte_total, byte_csv):
    """byte_total / byte_csv, atau None bila ukuran CSV tidak diketahui atau nol."""
    if not byte_csv:
        return None
    return byte_total / byte_csv


def baris_hdfs(skenario, storage, tahap, total_byte, total_file, log_byte, log_file, csv_byte) -> dict:
    return {
        "skenario": skenario, "storage": storage, "tahap": tahap,
        "byte_data": total_byte - log_byte, "byte_log": log_byte, "byte_total": total_byte,
        "jumlah_file": total_file - log_file, "jumlah_kunci": None,
        "byte_csv_sumber": csv_byte, "rasio_csv": hitung_rasio(total_byte, csv_byte),
    }


def baris_redis(skenario, tahap, used_memory, dbsize, csv_byte) -> dict:
    return {
        "skenario": skenario, "storage": "redis", "tahap": tahap,
        "byte_data": None, "byte_log": None, "byte_total": used_memory,
        "jumlah_file": None, "jumlah_kunci": dbsize,
        "byte_csv_sumber": csv_byte, "rasio_csv": hitung_rasio(used_memory, csv_byte),
    }


def tahap_valid(storage: str, tahap: str) -> bool:
    return tahap in (TAHAP_REDIS if storage == "redis" else TAHAP_HDFS)


def periksa_baris(baris: dict) -> list:
    """Pemeriksaan kewajaran satu baris ukuran. Mengembalikan daftar (nama, lulus, keterangan)."""
    storage = baris["storage"]
    hasil = []
    total = baris["byte_total"]
    hasil.append(("Ukuran total lebih dari 0", total is not None and total > 0, f"byte_total {total}"))
    csv_byte = baris["byte_csv_sumber"]
    hasil.append(("Ukuran CSV sumber di HDFS terbaca", csv_byte is not None and csv_byte > 0,
                  f"byte_csv_sumber {csv_byte}"))
    rasio = baris["rasio_csv"]
    if csv_byte:
        hasil.append(("Rasio sama dengan byte_total / byte_csv_sumber",
                      rasio is not None and abs(rasio - total / csv_byte) < 1e-9, f"rasio_csv {rasio}"))
    if storage == "redis":
        hasil.append(("Database UAS berisi kunci", (baris["jumlah_kunci"] or 0) > 0,
                      f"jumlah_kunci {baris['jumlah_kunci']}"))
        return hasil
    log = baris["byte_log"]
    hasil.append(("byte_data + byte_log = byte_total", baris["byte_data"] + log == total,
                  f"{baris['byte_data']} + {log} = {baris['byte_data'] + log}, total {total}"))
    hasil.append(("Ada file data", baris["jumlah_file"] > 0, f"jumlah_file {baris['jumlah_file']}"))
    if storage == "delta":
        hasil.append(("Delta punya _delta_log", log > 0, f"byte_log {log}"))
    else:
        hasil.append(("Parquet tidak punya _delta_log", log == 0, f"byte_log {log}"))
    return hasil


# ---------------------------------------------------------------- akses HDFS dan Redis

def ringkasan_hdfs(spark, uri):
    """(byte logis, jumlah file) isi folder atau berkas di HDFS."""
    jalur = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = jalur.getFileSystem(spark._jsc.hadoopConfiguration())
    ringkas = fs.getContentSummary(jalur)
    return int(ringkas.getLength()), int(ringkas.getFileCount())


def ukur_hdfs(spark, jalur_skenario, jalur_ada, skenario, storage, tahap) -> dict:
    tabel = jalur_skenario(skenario, storage)
    if not jalur_ada(spark, tabel):
        raise FileNotFoundError(f"Tabel {storage} tidak ada di HDFS: {tabel}")
    total_byte, total_file = ringkasan_hdfs(spark, tabel)
    log_byte, log_file = 0, 0
    if storage == "delta":
        log_byte, log_file = ringkasan_hdfs(spark, tabel.rstrip("/") + "/_delta_log")
    return baris_hdfs(skenario, storage, tahap, total_byte, total_file, log_byte, log_file, None)


def ukur_redis(host, port, db_uas):
    """(used_memory seluruh instance, DBSIZE database UAS, DBSIZE database 0)."""
    import redis

    if db_uas == 0:
        raise ValueError("REDIS_DB_UAS bernilai 0. Database 0 milik UTS dan tidak boleh dipakai UAS.")
    r = redis.Redis(host=host, port=port, db=db_uas, decode_responses=True)
    used = int(r.info("memory")["used_memory"])
    n_uas = int(r.dbsize())
    n_uts = int(redis.Redis(host=host, port=port, db=0).dbsize())  # hanya dibaca
    return used, n_uas, n_uts


# ---------------------------------------------------------------- CLI

def baca_argumen(argv=None):
    p = argparse.ArgumentParser(description="Ukur ukuran tabel HDFS dan memori Redis untuk U1")
    p.add_argument("--skenario", required=True, choices=["s1", "s2", "s3", "s4"])
    p.add_argument("--storage", required=True, choices=["delta", "parquet", "redis"])
    p.add_argument("--tahap", required=True, help="v0, r1 sampai r5 (Redis: v0 atau r5)")
    p.add_argument("--catat", action="store_true", help="Tulis satu baris ke results/ukuran.csv")
    p.add_argument("--log", help="Salin keluaran ke berkas log bukti (tidak boleh di results/)")
    return p.parse_args(argv)


def main() -> int:
    a = baca_argumen()
    if not tahap_valid(a.storage, a.tahap):
        print(f"[ GAGAL ] Tahap '{a.tahap}' tidak valid untuk {a.storage}. "
              f"Boleh: {TAHAP_REDIS if a.storage == 'redis' else TAHAP_HDFS}", file=sys.stderr)
        return 2
    if a.log and not jalur_log_aman(a.log):
        print("[ GAGAL ] Log tidak boleh ditulis ke results/. Pakai docs/bukti/uas/.", file=sys.stderr)
        return 2
    try:
        jalur_skenario = ambil("common.config", "jalur_skenario")
        if a.storage == "redis":
            host, port, db_uas = ambil("common.config", "REDIS_HOST", "REDIS_PORT", "REDIS_DB_UAS")
    except KonfigurasiBelumSiap as e:
        print(f"[ GAGAL ] {e}", file=sys.stderr)
        return 2

    from common.spark import buat_spark, jalur_ada  # impor di sini supaya fungsi murni bisa diuji tanpa Spark

    lap = Pelapor()
    spark = buat_spark("glc-uas-ukuran", delta=False)
    try:
        csv_byte = None
        csv_uri = jalur_skenario(a.skenario, "csv")
        if jalur_ada(spark, csv_uri):
            csv_byte, _ = ringkasan_hdfs(spark, csv_uri)
        if a.storage == "redis":
            used, n_uas, n_uts = ukur_redis(host, port, db_uas)
            baris = baris_redis(a.skenario, a.tahap, used, n_uas, csv_byte)
            lap.cetak(f"[*] Redis database {db_uas}: {n_uas} kunci. Database 0 (UTS) berisi {n_uts} kunci "
                      f"yang ikut dihitung dalam used_memory.")
        else:
            try:
                baris = ukur_hdfs(spark, jalur_skenario, jalur_ada, a.skenario, a.storage, a.tahap)
            except FileNotFoundError as e:
                print(f"[ GAGAL ] {e}", file=sys.stderr)
                return 1
            baris["byte_csv_sumber"] = csv_byte
            baris["rasio_csv"] = hitung_rasio(baris["byte_total"], csv_byte)
    finally:
        spark.stop()

    lap.cetak("=" * 70)
    for k, v in baris.items():
        lap.cetak(f"{k:16}: {v}")
    lap.cetak("=" * 70)
    for nama, ok, ket in periksa_baris(baris):
        lap.periksa(nama, ok, ket)
    lulus = lap.semua_lulus()
    lap.cetak("=" * 70)
    lap.cetak(f"KESIMPULAN ukuran: {'LULUS' if lulus else 'GAGAL'}")
    if lulus and a.catat:
        lap.cetak(f"[*] Dicatat ke {tambah_baris('ukuran.csv', baris)}")
    elif a.catat:
        lap.cetak("[*] Tidak dicatat karena ada pemeriksaan yang gagal")
    if a.log:
        lap.simpan(a.log, kepala_log("Ukuran (U1)", " ".join(sys.argv)))
        print(f"[*] Log: {a.log}")
    return 0 if lulus else 1


if __name__ == "__main__":
    sys.exit(main())
