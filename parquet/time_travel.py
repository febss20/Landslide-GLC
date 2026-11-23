"""Benchmark Q6 perbandingan versi Parquet (salinan v2 dibanding tabel terkini v5, Performance Analyst).

Membaca parquet_salinan_v2 dan parquet terkini, menghitung selisih_korban dan baris_berubah
dengan rumus identik delta/time_travel.py, membaca persiapan_detik dan persiapan_byte dari
_persiapan.json hasil parquet/salin_versi.py, lalu mencatat results/q6.csv bila --catat diberikan.

Contoh perintah di container spark:
    docker compose exec -T spark python parquet/time_travel.py --skenario s1 --cache hangat --catat --log docs/bukti/uas/Q6_parquet_s1.log
    docker compose exec -T spark python parquet/time_travel.py --skenario s1 --cache dingin --ulangan-ke 1 --catat --log docs/bukti/uas/Q6_parquet_s1.log
"""
import argparse
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import shlex
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmark import catat
from common import config
from common.kolom import KOLOM_BERSIH
from parquet import salin_versi
from scripts.data import revisi as t4a

VERSI_LAMA = 2
LABEL_VERSI_DIBACA = "v2_vs_v5"
KOLOM_SIDIK = [c for c in KOLOM_BERSIH if c != "event_id"]


def validasi_jalur_log(jalur_log: Path | None) -> None:
    if jalur_log is None:
        return
    tujuan = jalur_log.resolve()
    try:
        tujuan.relative_to(config.RESULTS_DIR.resolve())
    except ValueError:
        return
    raise ValueError(f"Log bukti tidak boleh ditulis ke results/: {jalur_log}")


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


def kepala_komit() -> str:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True, stderr=subprocess.DEVNULL
        ).strip()
    except Exception:
        return "tidak tersedia di container"


def hitung_selisih_df(lama, baru) -> tuple[int, int, float]:
    """Hitung selisih_korban dan baris_berubah persis rumus Q6 serta durasi ms."""
    from pyspark.sql import functions as F

    mulai = time.perf_counter()
    korban_baru = int(baru.agg(F.sum("fatality_count")).first()[0] or 0)
    korban_lama = int(lama.agg(F.sum("fatality_count")).first()[0] or 0)
    selisih_korban = korban_baru - korban_lama

    def sidik(df):
        ekspresi = [F.coalesce(F.col(c).cast("string"), F.lit("\u0000")) for c in KOLOM_SIDIK]
        return df.select("event_id", F.xxhash64(*ekspresi).alias("s"))

    baris_berubah = int(
        sidik(lama)
        .alias("a")
        .join(sidik(baru).alias("b"), "event_id")
        .filter(F.col("a.s") != F.col("b.s"))
        .count()
    )
    ms = (time.perf_counter() - mulai) * 1000.0
    return selisih_korban, baris_berubah, ms


def jalankan_q6_parquet(spark, jalur_v2: str, jalur_v5: str) -> tuple[int, int, float]:
    mulai = time.perf_counter()
    lama = spark.read.parquet(jalur_v2)
    baru = spark.read.parquet(jalur_v5)
    selisih_korban, baris_berubah, _ = hitung_selisih_df(lama, baru)
    ms = (time.perf_counter() - mulai) * 1000.0
    return selisih_korban, baris_berubah, ms


def hitung_acuan_koreksi_r3_r5(spark, skenario: str, jalur_delta: str) -> tuple[int, int]:
    from pyspark.sql import functions as F

    r3 = spark.read.parquet(config.jalur_skenario(skenario, "koreksi/r3")).select("event_id")
    r4_penuh = spark.read.parquet(config.jalur_skenario(skenario, "koreksi/r4"))
    r5 = spark.read.parquet(config.jalur_skenario(skenario, "koreksi/r5")).select("event_id")
    baris_berubah_target = int(r3.union(r4_penuh.select("event_id")).union(r5).distinct().count())

    df_v2 = spark.read.format("delta").option("versionAsOf", VERSI_LAMA).load(jalur_delta)
    sel_row = (
        r4_penuh.select("event_id", F.col("fatality_count").alias("k_fat"))
        .join(df_v2.select("event_id", F.col("fatality_count").alias("t_fat")), on="event_id", how="inner")
        .filter(F.col("t_fat").isNotNull())
        .agg(F.sum(F.col("k_fat") - F.col("t_fat")).alias("d"))
        .first()
    )
    selisih_korban_target = int(sel_row["d"] or 0)
    return selisih_korban_target, baris_berubah_target


def buat_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Benchmark Q6 perbandingan Parquet salinan v2 dibanding v5.")
    p.add_argument("--skenario", required=True, choices=("s1", "s2", "s3", "s4"))
    p.add_argument("--cache", required=True, choices=("hangat", "dingin"))
    p.add_argument("--ulangan", type=int, default=None, help="Jumlah ulangan hangat (bawaan 10)")
    p.add_argument("--ulangan-ke", type=int, default=1, help="Nomor ulangan dingin (1..3)")
    p.add_argument("--salinan", default="parquet_salinan_v2", help="Nama folder salinan v2 relatif (khusus uji gagal)")
    p.add_argument("--catat", action="store_true", help="Tulis hasil ke results/q6.csv")
    p.add_argument("--log", type=Path, default=None, help="Jalur berkas log bukti (di luar results/)")
    return p


def main(argv: list[str] | None = None) -> int:
    a = buat_parser().parse_args(argv)
    try:
        validasi_jalur_log(a.log)
        t4a.validasi_akar(config.UAS_ROOT)
    except ValueError as e:
        print(f"[ GAGAL ] {e}", file=sys.stderr)
        return 2

    log_file = None
    if a.log:
        a.log.parent.mkdir(parents=True, exist_ok=True)
        log_file = a.log.open("a", encoding="utf-8", newline="\n")

    def cetak(baris: str) -> None:
        print(baris, flush=True)
        if log_file:
            log_file.write(baris + "\n")
            log_file.flush()

    kode = 1
    spark = None
    try:
        jalur_v2 = config.jalur_skenario(a.skenario, a.salinan)
        jalur_v5 = config.jalur_skenario(a.skenario, "parquet")
        jalur_delta = config.jalur_skenario(a.skenario, "delta")

        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Performance Analyst")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python parquet/time_travel.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")
        for name in ("parquet/time_travel.py", "parquet/salin_versi.py", "common/config.py", "common/kolom.py", "common/spark.py"):
            cetak(f"# SHA256 kode {name} {sha256_berkas(ROOT / name)}")
        cetak(f"# Sumber lama={jalur_v2} baru={jalur_v5} cache={a.cache} catat={a.catat}")

        from common.spark import buat_spark, jalur_ada

        spark = buat_spark(f"Q6-parquet-{a.skenario}-{a.cache}", delta=True)
        if not jalur_ada(spark, jalur_v2) or not jalur_ada(spark, jalur_v5):
            cetak(f"[ GAGAL ] Sumber Parquet tidak lengkap: lama={jalur_v2} baru={jalur_v5}")
            kode = 2
            return kode

        meta = salin_versi.baca_metadata_persiapan(spark, jalur_v2)
        persiapan_detik = float(meta["persiapan_detik"])
        persiapan_byte = int(meta["persiapan_byte"])
        cetak(f"# Metadata persiapan: persiapan_detik={persiapan_detik:.3f} persiapan_byte={persiapan_byte}")

        catatan_baris = []
        hasil_terakhir = None

        if a.cache == "hangat":
            sk_w, bb_w, ms_w = jalankan_q6_parquet(spark, jalur_v2, jalur_v5)
            cetak(f"# Pemanasan: ms={ms_w:.3f} selisih_korban={sk_w} baris_berubah={bb_w}")
            n_ulang = a.ulangan if a.ulangan is not None else 10
            for i in range(1, n_ulang + 1):
                sk_i, bb_i, ms_i = jalankan_q6_parquet(spark, jalur_v2, jalur_v5)
                hasil_terakhir = (sk_i, bb_i)
                cetak(f"# Hangat {i}/{n_ulang}: ms={ms_i:.3f} selisih_korban={sk_i} baris_berubah={bb_i}")
                catatan_baris.append({
                    "waktu_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "skenario": a.skenario,
                    "storage": "parquet",
                    "versi_dibaca": LABEL_VERSI_DIBACA,
                    "cache": "hangat",
                    "ulangan": i,
                    "ms": ms_i,
                    "selisih_korban": sk_i,
                    "baris_berubah": bb_i,
                    "persiapan_detik": persiapan_detik,
                    "persiapan_byte": persiapan_byte,
                })
        else:
            sk_i, bb_i, ms_i = jalankan_q6_parquet(spark, jalur_v2, jalur_v5)
            hasil_terakhir = (sk_i, bb_i)
            cetak(f"# Dingin ulangan_ke={a.ulangan_ke}: ms={ms_i:.3f} selisih_korban={sk_i} baris_berubah={bb_i}")
            catatan_baris.append({
                "waktu_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "skenario": a.skenario,
                "storage": "parquet",
                "versi_dibaca": LABEL_VERSI_DIBACA,
                "cache": "dingin",
                "ulangan": a.ulangan_ke,
                "ms": ms_i,
                "selisih_korban": sk_i,
                "baris_berubah": bb_i,
                "persiapan_detik": persiapan_detik,
                "persiapan_byte": persiapan_byte,
            })

        # Verifikasi K1, K2, dan K4 di luar interval ukur.
        sk_aktual, bb_aktual = hasil_terakhir
        sk_target, bb_target = hitung_acuan_koreksi_r3_r5(spark, a.skenario, jalur_delta)
        d_lama = spark.read.format("delta").option("versionAsOf", VERSI_LAMA).load(jalur_delta)
        d_baru = spark.read.format("delta").load(jalur_delta)
        sk_delta, bb_delta, _ = hitung_selisih_df(d_lama, d_baru)

        hasil_cek = [
            (
                "K1 Parquet sama dengan Delta",
                sk_aktual == sk_delta and bb_aktual == bb_delta,
                f"parquet=({sk_aktual},{bb_aktual}) delta=({sk_delta},{bb_delta})",
            ),
            (
                "K2 nilai selisih_korban dan baris_berubah cocok koreksi R3..R5",
                sk_aktual == sk_target and bb_aktual == bb_target,
                f"selisih_korban={sk_aktual} (target {sk_target}) baris_berubah={bb_aktual} (target {bb_target})",
            ),
            (
                "K4 persiapan_byte dan persiapan_detik positif",
                persiapan_byte > 0 and persiapan_detik > 0,
                f"persiapan_byte={persiapan_byte} persiapan_detik={persiapan_detik:.3f}",
            ),
        ]

        for nama, ok, rincian in hasil_cek:
            cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} {nama}: {rincian}")

        lulus = all(ok for _, ok, _ in hasil_cek)
        if a.catat and lulus:
            for item in catatan_baris:
                catat.tambah_baris("q6.csv", item)
            cetak(f"# Ditulis {len(catatan_baris)} baris ke results/q6.csv")

        kode = 0 if lulus else 1
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        if spark is not None:
            spark.stop()
        cetak(f"KESIMPULAN Q6 parquet: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
