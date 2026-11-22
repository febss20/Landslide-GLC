#!/usr/bin/env python3
"""Ukur Q4 (agregasi tahun x kategori longsor) di Delta dan Parquet (Performance Analyst, kartu Q4).

Rujukan: rencana-implementasi-uas kartu Q4, bagian 2.4 (kolom q4.csv) dan bagian 4 (aturan pengukuran).

Query : groupBy(tahun, landslide_category) dengan count dan sum(fatality_count) pada SEMUA baris skenario, lalu collect().
Versi : v0 = tabel belum direvisi, v5 = sesudah R5. Delta dan Parquet dibaca TANPA time travel supaya setara.
        Skrip menolak jalan bila tabel tidak berada pada versi yang diminta:
          Delta   -> versi terakhir di DESCRIBE HISTORY harus 0 (v0) atau 5 (v5).
          Parquet -> berkas status <tabel>/_putaran (ditulis parquet/revisi.py) harus kosong atau tidak ada (v0) atau 5 (v5).
Cache : hangat = 1 pemanasan lalu 10 ulangan dalam satu proses. dingin = SATU eksekusi pada proses baru
        (jalankan `docker compose restart spark` lebih dulu, ulangi 3 kali dengan --nomor-dingin 1, 2, 3).
        Pemanasan tidak dicatat ke q4.csv agar jumlah baris sesuai kriteria (208 baris: hangat dan dingin saja).
Sesi  : Delta dan Parquet memakai konfigurasi SparkSession yang sama (delta=True) agar perbandingan adil.

Jalankan dari akar repositori di container spark (jangan dengan python -m, lihat D11):
    python benchmark/q4.py --skenario s1 --storage delta --versi v0 --cache hangat --catat
    docker compose restart spark
    python benchmark/q4.py --skenario s1 --storage parquet --versi v0 --cache dingin --nomor-dingin 1 --catat

Hasil benar (S1, v0): 112 kelompok, total 11.033 kejadian, total korban 31.061, KESIMPULAN Q4: LULUS, kode keluar 0.
Untuk S{n}: total kejadian 11.033 x f dan korban 31.061 x f. Pada v5 total korban tidak diperiksa karena R4 mengubahnya.
Kode keluar 1 bila hasil salah atau tabel tidak berada pada versi yang diminta, 2 bila ditolak (argumen atau konstanta T0/T1).
Tanpa --catat tidak ada yang ditulis ke results/. Angka hanya dicatat bila semua pemeriksaan lulus.
"""
import argparse
import os
import re
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from benchmark.catat import tambah_baris  # noqa: E402
from benchmark.umum import (KELOMPOK_Q4_S1, KORBAN_TOTAL_S1, KonfigurasiBelumSiap, Pelapor, ambil,  # noqa: E402
                            jalur_log_aman, kepala_log)
from common.kolom import JUMLAH_RECORD_DIHARAPKAN  # noqa: E402

ULANGAN_HANGAT = 10
PUTARAN_DIHARAPKAN = {"v0": 0, "v5": 5}


# ---------------------------------------------------------------- fungsi murni (diuji di tests/test_q4.py)

def normalisasi_putaran(teks) -> int:
    """Isi berkas _putaran menjadi nomor putaran. Kosong atau tidak ada berarti 0. Menerima '5' dan 'r5'."""
    if teks is None or not str(teks).strip():
        return 0
    cocok = re.search(r"(\d+)", str(teks))
    if not cocok:
        raise ValueError(f"isi _putaran tidak dikenal: {teks!r}")
    return int(cocok.group(1))


def periksa_hasil(hasil, faktor: int, versi: str) -> list:
    """hasil: daftar (tahun, kategori, jumlah, korban). Mengembalikan (nama, lulus, keterangan) atau (nama, None, ket) bila dilewati."""
    kelompok = len(hasil)
    total = sum(h[2] for h in hasil)
    pemeriksaan = [
        ("Jumlah kelompok tahun x kategori", kelompok == KELOMPOK_Q4_S1,
         f"diharapkan {KELOMPOK_Q4_S1}, didapat {kelompok}"),
        ("Total kejadian", total == JUMLAH_RECORD_DIHARAPKAN * faktor,
         f"diharapkan {JUMLAH_RECORD_DIHARAPKAN * faktor}, didapat {total}"),
    ]
    if versi == "v0":
        korban = sum(h[3] or 0 for h in hasil)
        pemeriksaan.append(("Total korban v0", korban == KORBAN_TOTAL_S1 * faktor,
                            f"diharapkan {KORBAN_TOTAL_S1 * faktor}, didapat {korban}"))
    else:
        pemeriksaan.append(("Total korban v5", None, "dilewati: R4 mengubah fatality_count (kriteria isi penuh ada di cek C46)"))
    return pemeriksaan


# ---------------------------------------------------------------- akses Spark

def versi_delta_terakhir(spark, tabel: str) -> int:
    from pyspark.sql import functions as F

    baris = spark.sql(f"DESCRIBE HISTORY delta.`{tabel}`").agg(F.max("version")).first()
    return int(baris[0])


def putaran_parquet(spark, tabel: str) -> int:
    """Baca <tabel>/_putaran lewat Hadoop FileSystem. Tidak ada berarti belum direvisi (0)."""
    jvm = spark._jvm
    jalur = jvm.org.apache.hadoop.fs.Path(tabel.rstrip("/") + "/_putaran")
    fs = jalur.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(jalur):
        return 0
    pembaca = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(fs.open(jalur), "UTF-8"))
    try:
        return normalisasi_putaran(pembaca.readLine())
    finally:
        pembaca.close()


def baca_tabel(spark, storage: str, tabel: str):
    if storage == "delta":
        return spark.read.format("delta").load(tabel)
    return spark.read.parquet(tabel)


def jalankan_q4(df):
    from pyspark.sql import functions as F

    return (df.groupBy("tahun", "landslide_category")
              .agg(F.count(F.lit(1)).alias("jumlah"), F.sum("fatality_count").alias("korban"))
              .collect())


def ukur(df):
    """Satu eksekusi: (milidetik, daftar (tahun, kategori, jumlah, korban))."""
    mulai = time.perf_counter()
    baris = jalankan_q4(df)
    ms = (time.perf_counter() - mulai) * 1000.0
    return ms, [(b["tahun"], b["landslide_category"], int(b["jumlah"]), b["korban"]) for b in baris]


# ---------------------------------------------------------------- CLI

def baca_argumen(argv=None):
    p = argparse.ArgumentParser(description="Ukur Q4 di Delta atau Parquet")
    p.add_argument("--skenario", required=True, choices=["s1", "s2", "s3", "s4"])
    p.add_argument("--storage", required=True, choices=["delta", "parquet"])
    p.add_argument("--versi", required=True, choices=["v0", "v5"])
    p.add_argument("--cache", required=True, choices=["hangat", "dingin"])
    p.add_argument("--nomor-dingin", type=int, choices=[1, 2, 3], help="Nomor ulangan cache dingin (wajib untuk dingin)")
    p.add_argument("--catat", action="store_true", help="Tulis ke results/q4.csv bila semua pemeriksaan lulus")
    p.add_argument("--log", help="Salin keluaran ke berkas log bukti (tidak boleh di results/)")
    a = p.parse_args(argv)
    if a.cache == "dingin" and a.nomor_dingin is None:
        p.error("--cache dingin wajib disertai --nomor-dingin 1, 2, atau 3")
    if a.cache == "hangat" and a.nomor_dingin is not None:
        p.error("--nomor-dingin hanya untuk --cache dingin")
    return a


def main() -> int:
    a = baca_argumen()
    if a.log and not jalur_log_aman(a.log):
        print("[ GAGAL ] Log tidak boleh ditulis ke results/. Pakai docs/bukti/uas/.", file=sys.stderr)
        return 2
    try:
        jalur_skenario, faktor_skenario = ambil("common.config", "jalur_skenario"), ambil("common.kolom", "FAKTOR_SKENARIO")
    except KonfigurasiBelumSiap as e:
        print(f"[ GAGAL ] {e}", file=sys.stderr)
        return 2
    faktor = faktor_skenario[a.skenario]

    from common.spark import buat_spark, jalur_ada

    spark = buat_spark("glc-uas-q4", delta=True)
    lap = Pelapor()
    try:
        tabel = jalur_skenario(a.skenario, a.storage)
        if not jalur_ada(spark, tabel):
            print(f"[ GAGAL ] Tabel {a.storage} tidak ada: {tabel}", file=sys.stderr)
            return 1
        harapan = PUTARAN_DIHARAPKAN[a.versi]
        ada = versi_delta_terakhir(spark, tabel) if a.storage == "delta" else putaran_parquet(spark, tabel)
        lap.periksa(f"{a.storage} berada pada putaran {harapan} ({a.versi})", ada == harapan,
                    f"terbaca putaran {ada}. Q4 {a.versi} hanya setara bila kedua storage pada putaran yang sama")
        if ada != harapan:
            lap.cetak(f"KESIMPULAN Q4: GAGAL")
            return 1

        df = baca_tabel(spark, a.storage, tabel)
        catatan_ms = []
        if a.cache == "hangat":
            ms_pemanasan, _ = ukur(df)
            lap.cetak(f"[*] Pemanasan (tidak dicatat): {ms_pemanasan:.3f} ms")
            for i in range(1, ULANGAN_HANGAT + 1):
                ms, hasil = ukur(df)
                catatan_ms.append((i, ms))
                lap.cetak(f"[*] hangat ulangan {i:2}: {ms:.3f} ms")
        else:
            ms, hasil = ukur(df)
            catatan_ms.append((a.nomor_dingin, ms))
            lap.cetak(f"[*] dingin nomor {a.nomor_dingin}: {ms:.3f} ms")
    finally:
        spark.stop()

    lap.cetak("=" * 70)
    for nama, ok, ket in periksa_hasil(hasil, faktor, a.versi):
        if ok is None:
            lap.dilewati(nama, ket)
        else:
            lap.periksa(nama, ok, ket)
    lulus = lap.semua_lulus()
    lap.cetak("=" * 70)
    lap.cetak(f"KESIMPULAN Q4: {'LULUS' if lulus else 'GAGAL'}")
    if lulus and a.catat:
        for ulangan, ms in catatan_ms:
            tambah_baris("q4.csv", {"skenario": a.skenario, "storage": a.storage, "versi": a.versi,
                                    "cache": a.cache, "ulangan": ulangan, "ms": ms, "baris_hasil": len(hasil)})
        lap.cetak(f"[*] {len(catatan_ms)} baris dicatat ke results/q4.csv")
    elif a.catat:
        lap.cetak("[*] Tidak dicatat karena ada pemeriksaan yang gagal")
    if a.log:
        lap.simpan(a.log, kepala_log("Q4", " ".join(sys.argv)))
        print(f"[*] Log: {a.log}")
    return 0 if lulus else 1


if __name__ == "__main__":
    sys.exit(main())
