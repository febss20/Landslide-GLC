#!/usr/bin/env python3
"""Muat CSV skenario UAS menjadi Parquet Snappy berpartisi `tahun` (Performance Analyst, kartu T3c).

Rujukan: rencana-implementasi-uas kartu T3c (dan T3b sebagai pasangannya), bagian 2.1 (skema bersih),
2.3 (jalur), 2.4 (load.csv), 4 (aturan pengukuran).

Alur:
  1. Tolak bila CSV sumber tidak ada (diperiksa SEBELUM menghapus apa pun) atau tujuan sudah ada tanpa --muat-ulang (kode 2).
  2. Untuk tiap ulangan: hapus tujuan bila ada, lalu baca CSV lewat baca_csv_bersih dan tulis Parquet Snappy,
     partisi tahun, mode errorifexists. Waktu (perf_counter) mencakup baca sampai tulis selesai, tanpa count().
  3. Verifikasi (kriteria T3c): jumlah baris, skema 23 kolom, 21 partisi tahun, isi sama dengan CSV (exceptAll dua arah),
     baris asli dan total korban, replikasi HDFS 1, dan isi sama dengan Delta v0 (exceptAll dua arah).
  4. Dengan --catat dan semua lulus: tulis satu baris results/load.csv per ulangan (storage=parquet, versi_sumber=csv).

Pembacaan CSV hanya lewat common/baca_csv.py (baca_csv_bersih). Opsi baca identik dengan Delta (syarat keadilan Rancangan bagian 7).

Jalankan dari akar repositori di container spark (jangan dengan python -m, lihat D11):
    python parquet/muat_skenario.py --skenario s1 --ulangan 3 --catat --log docs/bukti/uas/T3c_s1.log
    python parquet/muat_skenario.py --skenario s1 --muat-ulang
    python parquet/muat_skenario.py --skenario s1 --tanpa-bandingan-delta   (hanya bila Delta v0 belum ada)

Hasil benar (S1): semua [ LULUS ], KESIMPULAN muat Parquet: LULUS, kode keluar 0.
  S1: 11.033 baris, 23 kolom, 21 partisi, korban asli 31.061. S{n}: baris dan korban dikali faktor, baris asli tetap 11.033.
Dijalankan lagi tanpa --muat-ulang: ditolak, kode keluar 2. CSV sumber hilang: kode keluar 1 dan tabel lama tidak dihapus.
Opsi --sumber dan --tujuan dipakai hanya untuk uji gagal. Keduanya melarang --catat. Perbandingan isi tetap terhadap CSV resmi.
Kode keluar: 0 lulus, 1 ada pemeriksaan gagal, 2 ditolak (keadaan awal atau konstanta kartu T0/T1 belum ada).
"""
import argparse
import os
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from benchmark.catat import tambah_baris  # noqa: E402
from benchmark.umum import (JUMLAH_PARTISI_TAHUN, KORBAN_TOTAL_S1, KonfigurasiBelumSiap, Pelapor, ambil,  # noqa: E402
                            jalur_log_aman, kepala_log)
from common.kolom import JUMLAH_RECORD_DIHARAPKAN, KOLOM_TAHUN  # noqa: E402


# ---------------------------------------------------------------- fungsi murni (diuji di tests/test_muat_skenario_parquet.py)

def harapan_skenario(faktor: int) -> dict:
    """Angka yang harus dipenuhi tabel skenario dengan faktor f (Rancangan Tabel 5 dan bagian 3)."""
    return {
        "baris": JUMLAH_RECORD_DIHARAPKAN * faktor,
        "baris_asli": JUMLAH_RECORD_DIHARAPKAN,
        "korban": KORBAN_TOTAL_S1 * faktor,
        "korban_asli": KORBAN_TOTAL_S1,
        "partisi": JUMLAH_PARTISI_TAHUN,
    }


def periksa_skema(skema_ada: dict, skema_acuan: dict):
    """Bandingkan nama dan tipe kolom (dict nama -> tipe). Urutan diabaikan karena Parquet memindahkan kolom partisi ke akhir."""
    hilang = sorted(set(skema_acuan) - set(skema_ada))
    ekstra = sorted(set(skema_ada) - set(skema_acuan))
    tipe_beda = sorted(k for k in set(skema_acuan) & set(skema_ada) if skema_acuan[k] != skema_ada[k])
    ok = not (hilang or ekstra or tipe_beda)
    if ok:
        return True, f"{len(skema_ada)} kolom, nama dan tipe sesuai bagian 2.1"
    return False, f"hilang {hilang}, ekstra {ekstra}, tipe berbeda {[(k, skema_ada[k], skema_acuan[k]) for k in tipe_beda]}"


# ---------------------------------------------------------------- akses Spark dan HDFS

def tulis_parquet(spark, baca_csv_bersih, sumber: str, tujuan: str) -> float:
    """Baca CSV bersih lalu tulis Parquet. Mengembalikan detik dari awal baca sampai tulis selesai."""
    mulai = time.perf_counter()
    df = baca_csv_bersih(spark, sumber)
    (df.write.format("parquet")
       .option("compression", "snappy")
       .partitionBy(KOLOM_TAHUN)
       .mode("errorifexists")
       .save(tujuan))
    return time.perf_counter() - mulai


def hitung_replikasi_bukan_satu(spark, uri: str):
    """(jumlah file dengan replikasi selain 1, jumlah file). Pengganti pemeriksaan fsck dari dalam Spark (D25)."""
    jalur = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = jalur.getFileSystem(spark._jsc.hadoopConfiguration())
    it = fs.listFiles(jalur, True)
    salah, total = 0, 0
    while it.hasNext():
        status = it.next()
        total += 1
        if int(status.getReplication()) != 1:
            salah += 1
    return salah, total


def verifikasi(spark, lap, faktor, tujuan, sumber_resmi, delta_v0, bandingkan_delta, kolom_bersih, skema_bersih,
               baca_csv_bersih):
    from pyspark.sql import functions as F

    harapan = harapan_skenario(faktor)
    df = spark.read.parquet(tujuan)
    agg = df.agg(
        F.count(F.lit(1)).alias("baris"),
        F.countDistinct(KOLOM_TAHUN).alias("partisi"),
        F.sum(F.when(~F.col("is_synthetic"), 1).otherwise(0)).alias("baris_asli"),
        F.sum("fatality_count").alias("korban"),
        F.sum(F.when(~F.col("is_synthetic"), F.col("fatality_count"))).alias("korban_asli"),
    ).first()

    lap.periksa("Jumlah baris", agg["baris"] == harapan["baris"], f"diharapkan {harapan['baris']}, didapat {agg['baris']}")
    ada = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    acuan = {f.name: f.dataType.simpleString() for f in skema_bersih.fields}
    lap.periksa("Skema 23 kolom", *periksa_skema(ada, acuan))
    lap.periksa("Partisi tahun", agg["partisi"] == harapan["partisi"],
                f"diharapkan {harapan['partisi']}, didapat {agg['partisi']}")
    lap.periksa("Baris asli (is_synthetic = false)", agg["baris_asli"] == harapan["baris_asli"],
                f"diharapkan {harapan['baris_asli']}, didapat {agg['baris_asli']}")
    lap.periksa("Total korban baris asli", agg["korban_asli"] == harapan["korban_asli"],
                f"diharapkan {harapan['korban_asli']}, didapat {agg['korban_asli']}")
    lap.periksa("Total korban", agg["korban"] == harapan["korban"], f"diharapkan {harapan['korban']}, didapat {agg['korban']}")

    salah, total = hitung_replikasi_bukan_satu(spark, tujuan)
    lap.periksa("Replikasi HDFS 1 pada semua berkas (D25)", salah == 0 and total > 0,
                f"{salah} dari {total} berkas tidak berreplikasi 1")

    tabel = df.select(*kolom_bersih)  # select eksplisit karena kolom partisi berpindah ke akhir
    csv_resmi = baca_csv_bersih(spark, sumber_resmi).select(*kolom_bersih)
    lebih = tabel.exceptAll(csv_resmi).count()
    kurang = csv_resmi.exceptAll(tabel).count()
    lap.periksa("Isi sama dengan CSV sumber (exceptAll dua arah)", lebih == 0 and kurang == 0,
                f"baris lebih di tabel {lebih}, baris kurang di tabel {kurang}")

    if bandingkan_delta:
        delta = spark.read.format("delta").option("versionAsOf", 0).load(delta_v0).select(*kolom_bersih)
        lebih = tabel.exceptAll(delta).count()
        kurang = delta.exceptAll(tabel).count()
        lap.periksa("Isi sama dengan Delta v0 (exceptAll dua arah)", lebih == 0 and kurang == 0,
                    f"baris lebih di Parquet {lebih}, baris kurang di Parquet {kurang}")
    else:
        lap.dilewati("Isi sama dengan Delta v0", "Dilewati dengan --tanpa-bandingan-delta. Kriteria 10 T3c belum terbukti, "
                     "jalankan ulang tanpa opsi itu atau lewat cek C24 setelah T3b selesai.")
    return int(agg["baris"])


# ---------------------------------------------------------------- CLI

def baca_argumen(argv=None):
    p = argparse.ArgumentParser(description="Muat CSV skenario UAS menjadi Parquet Snappy berpartisi tahun")
    p.add_argument("--skenario", required=True, choices=["s1", "s2", "s3", "s4"])
    p.add_argument("--muat-ulang", action="store_true", help="Hapus Parquet yang sudah ada lalu tulis dari awal")
    p.add_argument("--ulangan", type=int, default=1, help="Jumlah muat untuk L1 (3 untuk pencatatan resmi)")
    p.add_argument("--catat", action="store_true", help="Tulis results/load.csv bila semua pemeriksaan lulus")
    p.add_argument("--catatan", default="", help="Catatan di load.csv, misalnya 'ada unduhan jar'")
    p.add_argument("--tanpa-bandingan-delta", action="store_true", help="Lewati kriteria 10 (Delta v0 belum ada)")
    p.add_argument("--sumber", help="CSV sumber alternatif di HDFS (hanya uji gagal)")
    p.add_argument("--tujuan", help="Jalur Parquet alternatif di HDFS (hanya uji gagal)")
    p.add_argument("--log", help="Salin keluaran ke berkas log bukti (tidak boleh di results/)")
    a = p.parse_args(argv)
    if a.ulangan < 1:
        p.error("--ulangan minimal 1")
    if a.catat and (a.sumber or a.tujuan):
        p.error("--catat tidak boleh dipakai bersama --sumber atau --tujuan (angka resmi hanya dari jalur resmi)")
    return a


def main() -> int:
    a = baca_argumen()
    if a.log and not jalur_log_aman(a.log):
        print("[ GAGAL ] Log tidak boleh ditulis ke results/. Pakai docs/bukti/uas/.", file=sys.stderr)
        return 2
    try:
        jalur_skenario = ambil("common.config", "jalur_skenario")
        faktor_skenario, kolom_bersih = ambil("common.kolom", "FAKTOR_SKENARIO", "KOLOM_BERSIH")
        baca_csv_bersih, skema_bersih = ambil("common.baca_csv", "baca_csv_bersih", "SKEMA_BERSIH", kartu="T1")
    except KonfigurasiBelumSiap as e:
        print(f"[ GAGAL ] {e}", file=sys.stderr)
        return 2
    faktor = faktor_skenario[a.skenario]

    from common.spark import buat_spark, hapus_jalur, jalur_ada

    sumber_resmi = jalur_skenario(a.skenario, "csv")
    sumber = a.sumber or sumber_resmi
    tujuan = a.tujuan or jalur_skenario(a.skenario, "parquet")
    delta_v0 = jalur_skenario(a.skenario, "delta")

    lap = Pelapor()
    lap.cetak(f"[*] Sumber CSV : {sumber}")
    lap.cetak(f"[*] Tujuan     : {tujuan}")
    spark = buat_spark("glc-uas-parquet-muat", delta=not a.tanpa_bandingan_delta)
    try:
        for uri, nama in ((sumber, "CSV sumber"), (sumber_resmi, "CSV resmi")):
            if not jalur_ada(spark, uri):
                print(f"[ GAGAL ] {nama} tidak ada di HDFS: {uri}. Tabel lama tidak disentuh.", file=sys.stderr)
                return 1
        if not a.tanpa_bandingan_delta and not jalur_ada(spark, delta_v0):
            print(f"[ GAGAL ] Delta v0 tidak ada: {delta_v0}. Tunggu T3b, atau pakai --tanpa-bandingan-delta.", file=sys.stderr)
            return 1
        if jalur_ada(spark, tujuan) and not a.muat_ulang:
            print(f"[ GAGAL ] Tujuan sudah ada: {tujuan}. Pakai --muat-ulang untuk menulis ulang.", file=sys.stderr)
            return 2

        durasi, baris_ulangan = [], []
        for i in range(1, a.ulangan + 1):
            if jalur_ada(spark, tujuan):
                lap.cetak(f"[*] Ulangan {i}: menghapus tabel lama")
                hapus_jalur(spark, tujuan)
            detik = tulis_parquet(spark, baca_csv_bersih, sumber, tujuan)
            n = spark.read.parquet(tujuan).count()  # di luar waktu yang diukur
            durasi.append(detik)
            baris_ulangan.append(n)
            lap.cetak(f"[*] Ulangan {i}: {n} baris dalam {detik:.3f} detik")

        lap.cetak("[*] Verifikasi baca balik")
        lap.cetak("=" * 70)
        verifikasi(spark, lap, faktor, tujuan, sumber_resmi, delta_v0, not a.tanpa_bandingan_delta, kolom_bersih,
                   skema_bersih, baca_csv_bersih)
        harapan = harapan_skenario(faktor)["baris"]
        lap.periksa("Semua ulangan menghasilkan jumlah baris yang sama", all(n == harapan for n in baris_ulangan),
                    f"diharapkan {harapan}, didapat {baris_ulangan}")
    finally:
        spark.stop()

    lulus = lap.semua_lulus()
    lap.cetak("=" * 70)
    lap.cetak(f"KESIMPULAN muat Parquet: {'LULUS' if lulus else 'GAGAL'}")
    if lulus and a.catat:
        for i, (detik, n) in enumerate(zip(durasi, baris_ulangan), 1):
            tambah_baris("load.csv", {"skenario": a.skenario, "storage": "parquet", "versi_sumber": "csv",
                                      "ulangan": i, "baris": n, "detik": detik, "baris_per_detik": n / detik,
                                      "catatan": a.catatan})
        lap.cetak(f"[*] {len(durasi)} baris dicatat ke results/load.csv")
    elif a.catat:
        lap.cetak("[*] Tidak dicatat karena ada pemeriksaan yang gagal")
    if a.log:
        lap.simpan(a.log, kepala_log("Muat Parquet UAS (T3c)", " ".join(sys.argv)))
        print(f"[*] Log: {a.log}")
    return 0 if lulus else 1


if __name__ == "__main__":
    sys.exit(main())
