"""Muat CSV mentah GLC dari HDFS menjadi tabel Delta v0 (Storage Engineer B).

Jalankan dari akar repositori:
    docker compose exec -T spark python delta/muat_raw.py                 # muat pertama
    docker compose exec -T spark python delta/muat_raw.py --muat-ulang    # hapus tabel, lalu muat lagi

Hasil: tabel Delta di DELTA_V0 dengan partisi `tahun`, 31 kolom asli bertipe teks, dan tepat satu commit (v0).
Tidak ada cleaning: isi sel persis seperti di CSV (kontrak-teknis bagian 7).

Tanpa --muat-ulang, skrip menolak berjalan kalau tabel sudah ada. Menimpa tabel Delta akan membuat commit kedua,
sedangkan kontrak meminta satu commit. Karena itu muat ulang = hapus folder tabel, lalu tulis dari awal.
CSV mentah diperiksa ada lebih dulu. Tanpa itu, muat ulang menghapus tabel lalu gagal membaca sumber, dan tabel hilang.

Kode keluar: 0 lulus, 1 gagal (sumber tidak ada atau ada uji yang gagal), 2 ditolak karena tabel sudah ada.

Pemeriksaan di akhir hanya uji cepat angka acuan (docs/angka-acuan.md). Bukti resminya tetap benchmark/cek_roundtrip.py.
"""
import argparse
import sys

from pyspark.sql import functions as F

from common.baca_csv import baca_csv_mentah, tambah_tahun
from common.config import DELTA_V0, RAW_CSV
from common.kolom import JUMLAH_KOLOM, JUMLAH_RECORD_DIHARAPKAN, KOLOM_ASLI, KOLOM_TAHUN

# Angka dari docs/angka-acuan.md. Kosong berarti null atau string kosong (keputusan D4).
KOSONG_ACUAN = {
    "source_name": 0, "source_link": 846, "event_id": 0, "event_date": 0, "event_time": 11033,
    "event_title": 0, "event_description": 862, "location_description": 102, "location_accuracy": 2,
    "landslide_category": 1, "landslide_trigger": 23, "landslide_size": 9, "landslide_setting": 69,
    "fatality_count": 1385, "injury_count": 5674, "storm_name": 10456, "photo_link": 9537, "notes": 10716,
    "event_import_source": 1563, "event_import_id": 1562, "country_name": 1562, "country_code": 1562,
    "admin_division_name": 1637, "admin_division_population": 1562, "gazeteer_closest_point": 1563,
    "gazeteer_distance": 1562, "submitted_date": 10, "created_date": 1, "last_edited_date": 0,
    "longitude": 0, "latitude": 0,
}
ID_MULTILINE_ACUAN = {"955", "4713", "7148", "10276", "10799", "10568", "10979"}
JUMLAH_TAHUN_ACUAN = 21


def hitung_kosong(df) -> dict:
    """Jumlah nilai kosong (null atau string kosong) per kolom asli, dalam satu kali pemindaian."""
    kolom = [
        F.sum(F.when(F.col(k).isNull() | (F.col(k) == ""), 1).otherwise(0)).alias(k) for k in KOLOM_ASLI
    ]
    baris = df.agg(*kolom).first()
    return {k: int(baris[k] or 0) for k in KOLOM_ASLI}


def id_multiline(df) -> set:
    """event_id record yang memuat baris baru di dalam salah satu selnya."""
    gabungan = F.concat_ws("\x1f", *[F.col(k) for k in KOLOM_ASLI])
    return {r["event_id"] for r in df.filter(gabungan.contains("\n")).select("event_id").collect()}


def periksa_dasar(df) -> list:
    """Uji cepat angka acuan pada DataFrame. Mengembalikan daftar (nama, lulus, rincian)."""
    hasil = []
    jumlah = df.count()
    hasil.append(("Jumlah record 11.033", jumlah == JUMLAH_RECORD_DIHARAPKAN, f"terbaca {jumlah}"))

    kolom_asli_ada = [k for k in df.columns if k != KOLOM_TAHUN]
    sama = kolom_asli_ada == KOLOM_ASLI
    hasil.append((f"{JUMLAH_KOLOM} kolom asli sama urutannya, ditambah `{KOLOM_TAHUN}`",
                  sama and KOLOM_TAHUN in df.columns, f"{len(df.columns)} kolom total"))

    jumlah_tahun = df.select(KOLOM_TAHUN).distinct().count()
    hasil.append((f"{JUMLAH_TAHUN_ACUAN} nilai tahun (jumlah partisi)", jumlah_tahun == JUMLAH_TAHUN_ACUAN,
                  f"terbaca {jumlah_tahun}"))

    kosong = hitung_kosong(df)
    beda = {k: (kosong[k], KOSONG_ACUAN[k]) for k in KOLOM_ASLI if kosong[k] != KOSONG_ACUAN[k]}
    hasil.append(("Nilai kosong per kolom sama dengan acuan (31 kolom)", not beda,
                  "semua cocok" if not beda else f"beda (terbaca, acuan): {beda}"))

    multiline = id_multiline(df)
    hasil.append(("7 record multiline utuh", multiline == ID_MULTILINE_ACUAN,
                  f"terbaca {sorted(multiline, key=int)}"))
    return hasil


def riwayat_delta(spark, jalur: str) -> list:
    """Daftar (version, operation) dari DESCRIBE HISTORY, urut naik.

    Memakai SQL, bukan `from delta.tables import ...`, supaya aman dari bentrok nama folder `delta/` (D11).
    """
    baris = spark.sql(f"DESCRIBE HISTORY delta.`{jalur}`").select("version", "operation").collect()
    return sorted((int(r["version"]), r["operation"]) for r in baris)


def main() -> int:
    parser = argparse.ArgumentParser(description="Muat CSV mentah GLC menjadi tabel Delta v0.")
    parser.add_argument("--muat-ulang", action="store_true",
                        help="hapus tabel Delta yang ada lalu muat dari awal (tetap satu commit)")
    args = parser.parse_args()

    # Impor di sini agar `--help` tidak perlu menyalakan JVM.
    from common.spark import buat_spark, hapus_jalur, jalur_ada

    spark = buat_spark("muat_raw_delta")
    try:
        if not jalur_ada(spark, RAW_CSV):
            print(f"GAGAL: CSV mentah tidak ada di HDFS: {RAW_CSV}. Tabel Delta tidak disentuh.")
            print("Jalankan python scripts/salin_ke_hdfs.py lebih dulu.")
            return 1

        if jalur_ada(spark, DELTA_V0):
            if not args.muat_ulang:
                print(f"Tabel sudah ada di {DELTA_V0}. Menimpanya akan membuat commit kedua.")
                print("Jalankan lagi dengan --muat-ulang kalau memang ingin memuat dari awal.")
                return 2
            print(f"--muat-ulang: menghapus {DELTA_V0}")
            hapus_jalur(spark, DELTA_V0)

        print(f"Membaca  : {RAW_CSV}")
        df = tambah_tahun(baca_csv_mentah(spark, RAW_CSV))
        print(f"Menulis  : {DELTA_V0} (partisi {KOLOM_TAHUN}, satu commit)")
        df.write.format("delta").partitionBy(KOLOM_TAHUN).mode("errorifexists").save(DELTA_V0)

        tabel = spark.read.format("delta").option("versionAsOf", 0).load(DELTA_V0)
        pemeriksaan = periksa_dasar(tabel)
        riwayat = riwayat_delta(spark, DELTA_V0)
        pemeriksaan.append(("Riwayat tepat satu commit WRITE (v0)", riwayat == [(0, "WRITE")], str(riwayat)))
    finally:
        spark.stop()

    print("\nHasil uji cepat:")
    gagal = []
    for nama, lulus, rincian in pemeriksaan:
        print(f"[ {'LULUS' if lulus else 'GAGAL'} ] {nama} ({rincian})")
        if not lulus:
            gagal.append(nama)
    print(f"HASIL: {'LULUS' if not gagal else 'GAGAL (' + '; '.join(gagal) + ')'}")
    if not gagal:
        print("Langkah berikut: python delta/baca_keluar.py, lalu benchmark/cek_roundtrip.py pada exports/delta.")
    return 0 if not gagal else 1


if __name__ == "__main__":
    sys.exit(main())
