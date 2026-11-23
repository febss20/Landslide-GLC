"""Hitung tabel agregat analitik A1 sampai B4, kubus, dan akurasi dari baris asli Delta (T5, Performance Analyst).

Jalankan dari akar repositori di container spark:
    docker compose exec -T spark python analitik/agregat.py --versi v0 --log docs/bukti/uas/T5_v0.log
    docker compose exec -T spark python analitik/agregat.py --versi v5 --log docs/bukti/uas/T5_v5.log

Menulis Delta ke AGREGAT_ROOT/{kode} (replaceWhere per versi) dan CSV ke results/analitik/{kode}.csv.
"""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path, PurePosixPath
import shlex
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common import config
from common.kolom import FAKTOR_SKENARIO, JUMLAH_RECORD_DIHARAPKAN

# Angka acuan dari rencana implementasi bagian 3.T5 dan Lampiran B.
TOTAL_KORBAN_V0_ACUAN = 31061
KUBUS_V0_ACUAN = 4341
AKURASI_V0_ACUAN = 569
A1_V0_ACUAN = 112
B2_JUMLAH_V0_ACUAN = 10988
AKURASI_JAUH = ("25km", "50km", "100km", "250km")

KOLOM_AGREGAT = {
    "a1": ["versi", "tahun", "kategori", "jumlah", "korban"],
    "a2": ["versi", "bulan", "kode", "jumlah"],
    "a3": ["versi", "kode", "negara", "jumlah", "korban"],
    "a4": ["versi", "lingkup", "peringkat", "event_id", "judul", "korban", "kode"],
    "a5": ["versi", "pemicu", "ukuran", "jumlah"],
    "b1": ["versi", "pemicu", "kategori", "terisi", "total_korban", "rata_korban", "proporsi_berkorban"],
    "b2": ["versi", "tahun", "jumlah", "sumber"],
    "b3": ["ukuran", "nilai_v0", "nilai_v5", "selisih"],
    "b4": ["versi", "kode", "jumlah", "proporsi_exact", "proporsi_25km_lebih"],
    "kubus": ["versi", "tahun", "bulan", "kode", "kategori", "pemicu", "jumlah", "korban", "berkorban", "terisi"],
    "akurasi": ["versi", "kode", "akurasi", "jumlah"],
}
KODE_PER_VERSI = ("a1", "a2", "a3", "a4", "a5", "b1", "b2", "b4", "kubus", "akurasi")


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


def validasi_akar(jalur_root: str, nama_var: str) -> None:
    root = PurePosixPath(jalur_root)
    if (
        not root.is_absolute()
        or len(root.parts) < 3
        or ".." in root.parts
        or "\\" in jalur_root
        or ":" in jalur_root
        or root.parts[1] != "glc"
        or root.parts[2] in ("raw", "delta", "parquet")
    ):
        raise ValueError(f"{nama_var} harus jalur absolut di bawah /glc dan terpisah dari UTS")


def jalur_agregat(kode: str) -> str:
    validasi_akar(config.AGREGAT_ROOT, "AGREGAT_ROOT")
    return f"{config.HDFS_URI.rstrip('/')}/{config.AGREGAT_ROOT.lstrip('/')}/{kode}"


def format_nilai_csv(val) -> str:
    if val is None:
        return ""
    if isinstance(val, float):
        return f"{val:.6f}"
    return str(val)


def urutkan_tabel(df, kode: str):
    """Terapkan urutan baris deterministik yang sama baik setelah baca HDFS maupun langsung."""
    from pyspark.sql import functions as F
    if kode == "a3":
        return df.orderBy("versi", F.desc("jumlah"), "kode")
    if kode == "b3":
        return df.orderBy("ukuran")
    if kode == "kubus":
        return df.orderBy("versi", "tahun", "bulan", "kode", "kategori", "pemicu")
    return df.orderBy(*KOLOM_AGREGAT[kode][:3])


def tulis_csv_hasil(df, kode: str, dir_csv: Path) -> int:
    """Tulis seluruh isi tabel agregat (semua versi) ke results/analitik/{kode}.csv secara deterministik."""
    kolom = KOLOM_AGREGAT[kode]
    dir_csv.mkdir(parents=True, exist_ok=True)
    tujuan = dir_csv / f"{kode}.csv"
    baris = urutkan_tabel(df, kode).select(*kolom).collect()
    with tujuan.open("w", encoding="utf-8", newline="") as f:
        penulis = csv.writer(f, lineterminator="\n")
        penulis.writerow(kolom)
        for r in baris:
            penulis.writerow([format_nilai_csv(r[k]) for k in kolom])
    return len(baris)


def simpan_delta_versi(spark, df, kode: str, label_versi: str) -> None:
    from common.spark import jalur_ada

    uri = jalur_agregat(kode)
    kolom = KOLOM_AGREGAT[kode]
    df_out = df.select(*kolom)
    if kode == "b3" or not jalur_ada(spark, uri):
        df_out.write.format("delta").mode("overwrite").save(uri)
    else:
        (
            df_out.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"versi = '{label_versi}'")
            .save(uri)
        )


def hitung_semua_versi(df_sumber, label_versi: str, filter_asli: bool = True) -> dict:
    """Bangun 10 DataFrame agregat untuk satu versi (v0 atau v5)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    df = df_sumber.filter(~F.col("is_synthetic")) if filter_asli else df_sumber
    df = (
        df.withColumn("kode", F.coalesce(F.col("country_code"), F.lit("XX")))
        .withColumn("kategori", F.coalesce(F.col("landslide_category"), F.lit("kosong")))
        .withColumn("pemicu", F.coalesce(F.col("landslide_trigger"), F.lit("kosong")))
        .withColumn("ukuran_norm", F.coalesce(F.col("landslide_size"), F.lit("kosong")))
        .withColumn("akurasi_norm", F.coalesce(F.col("location_accuracy"), F.lit("kosong")))
        .withColumn("versi", F.lit(label_versi))
    )

    # A1: tren kejadian dan korban per tahun dan kategori
    a1 = (
        df.groupBy("versi", "tahun", "kategori")
        .agg(
            F.count("*").alias("jumlah"),
            F.coalesce(F.sum("fatality_count"), F.lit(0)).alias("korban"),
        )
        .orderBy("versi", "tahun", "kategori")
    )

    # A2: sebaran bulanan per kode negara
    a2 = (
        df.groupBy("versi", "bulan", "kode")
        .agg(F.count("*").alias("jumlah"))
        .orderBy("versi", "bulan", "kode")
    )

    # A3: ringkasan per kode negara dengan nama negara terbanyak per kode (CZ punya dua nama)
    nama_terbanyak = (
        df.filter(F.col("kode") != "XX")
        .groupBy("kode", "country_name")
        .agg(F.count("*").alias("cnt"))
        .withColumn("rn", F.row_number().over(Window.partitionBy("kode").orderBy(F.desc("cnt"), F.asc("country_name"))))
        .filter(F.col("rn") == 1)
        .select("kode", F.col("country_name").alias("negara_utama"))
    )
    a3 = (
        df.groupBy("versi", "kode")
        .agg(
            F.count("*").alias("jumlah"),
            F.coalesce(F.sum("fatality_count"), F.lit(0)).alias("korban"),
        )
        .join(nama_terbanyak, on="kode", how="left")
        .withColumn(
            "negara",
            F.when(F.col("kode") == "XX", F.lit("Tanpa negara")).otherwise(F.coalesce(F.col("negara_utama"), F.col("kode"))),
        )
        .select("versi", "kode", "negara", "jumlah", "korban")
        .orderBy("versi", F.desc("jumlah"), "kode")
    )

    # A4: 10 teratas global dan per kode negara, urutan baku Redis (skor turun, event_id teks turun)
    berkorban_terisi = df.filter(F.col("fatality_count").isNotNull())
    w_global = Window.partitionBy("versi").orderBy(F.desc("fatality_count"), F.desc(F.col("event_id").cast("string")))
    a4_global = (
        berkorban_terisi.withColumn("peringkat", F.row_number().over(w_global))
        .filter(F.col("peringkat") <= 10)
        .select(
            "versi",
            F.lit("global").alias("lingkup"),
            "peringkat",
            "event_id",
            F.coalesce(F.col("event_title"), F.lit("")).alias("judul"),
            F.col("fatality_count").alias("korban"),
            "kode",
        )
    )
    w_negara = Window.partitionBy("versi", "kode").orderBy(F.desc("fatality_count"), F.desc(F.col("event_id").cast("string")))
    a4_negara = (
        berkorban_terisi.withColumn("peringkat", F.row_number().over(w_negara))
        .filter(F.col("peringkat") <= 10)
        .select(
            "versi",
            F.col("kode").alias("lingkup"),
            "peringkat",
            "event_id",
            F.coalesce(F.col("event_title"), F.lit("")).alias("judul"),
            F.col("fatality_count").alias("korban"),
            "kode",
        )
    )
    a4 = a4_global.unionByName(a4_negara).orderBy("versi", "lingkup", "peringkat")

    # A5: komposisi pemicu dan ukuran
    a5 = (
        df.groupBy("versi", "pemicu", F.col("ukuran_norm").alias("ukuran"))
        .agg(F.count("*").alias("jumlah"))
        .orderBy("versi", "pemicu", "ukuran")
    )

    # B1: korban menurut pemicu dan kategori (penyebut hanya baris dengan korban terisi, D33)
    b1_dasar = df.groupBy("versi", "pemicu", "kategori").agg(
        F.sum(F.when(F.col("fatality_count").isNotNull(), 1).otherwise(0)).alias("terisi"),
        F.coalesce(F.sum("fatality_count"), F.lit(0)).alias("total_korban"),
        F.sum(F.when(F.col("fatality_count") > 0, 1).otherwise(0)).alias("berkorban"),
    )
    b1 = (
        b1_dasar.withColumn(
            "rata_korban",
            F.when(F.col("terisi") > 0, F.col("total_korban").cast("double") / F.col("terisi").cast("double")),
        )
        .withColumn(
            "proporsi_berkorban",
            F.when(F.col("terisi") > 0, F.col("berkorban").cast("double") / F.col("terisi").cast("double")),
        )
        .select("versi", "pemicu", "kategori", "terisi", "total_korban", "rata_korban", "proporsi_berkorban")
        .orderBy("versi", "pemicu", "kategori")
    )

    # B2: cakupan sumber pelaporan per tahun 2007 sampai 2017
    b2 = (
        df.filter(F.col("tahun").between(2007, 2017))
        .groupBy("versi", "tahun")
        .agg(
            F.count("*").alias("jumlah"),
            F.countDistinct("source_name").alias("sumber"),
        )
        .orderBy("versi", "tahun")
    )

    # B4: ketelitian lokasi per kode negara
    b4 = (
        df.groupBy("versi", "kode")
        .agg(
            F.count("*").alias("jumlah"),
            F.sum(F.when(F.col("location_accuracy") == "exact", 1).otherwise(0)).alias("n_exact"),
            F.sum(F.when(F.col("location_accuracy").isin(*AKURASI_JAUH), 1).otherwise(0)).alias("n_jauh"),
        )
        .withColumn("proporsi_exact", F.col("n_exact").cast("double") / F.col("jumlah").cast("double"))
        .withColumn("proporsi_25km_lebih", F.col("n_jauh").cast("double") / F.col("jumlah").cast("double"))
        .select("versi", "kode", "jumlah", "proporsi_exact", "proporsi_25km_lebih")
        .orderBy("versi", "kode")
    )

    # Kubus dashboard (hanya baris asli)
    kubus = (
        df.groupBy("versi", "tahun", "bulan", "kode", "kategori", "pemicu")
        .agg(
            F.count("*").alias("jumlah"),
            F.coalesce(F.sum("fatality_count"), F.lit(0)).alias("korban"),
            F.sum(F.when(F.col("fatality_count") > 0, 1).otherwise(0)).alias("berkorban"),
            F.sum(F.when(F.col("fatality_count").isNotNull(), 1).otherwise(0)).alias("terisi"),
        )
        .orderBy("versi", "tahun", "bulan", "kode", "kategori", "pemicu")
    )

    # Akurasi per kode negara
    akurasi = (
        df.groupBy("versi", "kode", F.col("akurasi_norm").alias("akurasi"))
        .agg(F.count("*").alias("jumlah"))
        .orderBy("versi", "kode", "akurasi")
    )

    return {
        "a1": a1,
        "a2": a2,
        "a3": a3,
        "a4": a4,
        "a5": a5,
        "b1": b1,
        "b2": b2,
        "b4": b4,
        "kubus": kubus,
        "akurasi": akurasi,
    }


def hitung_b3(spark, jalur_delta: str, filter_asli: bool = True):
    """Hitung perbandingan v0 dibanding v5 (B3) dari Delta versionAsOf 0 dan 5."""
    from pyspark.sql import functions as F
    from common.kolom import KOLOM_BERSIH

    df0 = spark.read.format("delta").option("versionAsOf", 0).load(jalur_delta)
    df5 = spark.read.format("delta").option("versionAsOf", 5).load(jalur_delta)
    if filter_asli:
        df0 = df0.filter(~F.col("is_synthetic"))
        df5 = df5.filter(~F.col("is_synthetic"))

    def ringkas(df):
        r = df.agg(
            F.coalesce(F.sum("fatality_count"), F.lit(0)).alias("korban"),
            F.sum(F.when(F.col("country_code").isNull(), 1).otherwise(0)).alias("negara_kosong"),
            F.sum(F.when(F.col("event_import_source") == "test", 1).otherwise(0)).alias("test"),
            F.sum(F.when(F.col("location_accuracy") == "exact", 1).otherwise(0)).alias("exact"),
            F.sum(F.when(F.col("landslide_trigger") == "unknown", 1).otherwise(0)).alias("pemicu_unknown"),
        ).first()
        return {k: int(r[k] or 0) for k in ("korban", "negara_kosong", "test", "exact", "pemicu_unknown")}

    m0 = ringkas(df0)
    m5 = ringkas(df5)
    kol_banding = [c for c in KOLOM_BERSIH if c != "event_id"]

    def sidik(df):
        return df.select(
            "event_id",
            F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit("\u0000")) for c in kol_banding]).alias("s"),
        )

    baris_berubah = (
        sidik(df0).alias("a").join(sidik(df5).alias("b"), "event_id")
        .filter(F.col("a.s") != F.col("b.s"))
        .count()
    )

    data = [("baris_berubah", 0, int(baris_berubah), int(baris_berubah))]
    for u in ("korban", "negara_kosong", "test", "exact", "pemicu_unknown"):
        data.append((u, m0[u], m5[u], m5[u] - m0[u]))
    return spark.createDataFrame(data, schema=KOLOM_AGREGAT["b3"])


def kepala_komit() -> str:
    dari_env = os.getenv("KOMIT_SUMBER", "").strip()
    if dari_env:
        return dari_env
    if shutil.which("git"):
        r = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True)
        if r.returncode == 0 and r.stdout.strip():
            return r.stdout.strip()
    return "tidak tersedia di container"


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Hitung tabel agregat analitik UAS dari Delta baris asli.")
    p.add_argument("--versi", choices=["v0", "v5", "semua"], required=True)
    p.add_argument("--skenario", choices=list(FAKTOR_SKENARIO), default="s1", help="Skenario sumber (bawaan s1, s4 untuk uji K5)")
    p.add_argument("--dir-csv", type=Path, help="Folder keluaran CSV pengganti (untuk uji K5 atau uji gagal)")
    p.add_argument("--tanpa-simpan-hdfs", action="store_true", help="Hanya tulis CSV ke --dir-csv tanpa menulis /glc/agregat")
    p.add_argument("--tanpa-filter-asli", action="store_true", help="Nonaktifkan filter is_synthetic=false (khusus uji gagal T5)")
    p.add_argument("--log", type=Path, help="Salin keluaran ke berkas log (tidak boleh di results/)")
    a = p.parse_args(argv)

    if a.tanpa_filter_asli and not a.tanpa_simpan_hdfs:
        p.error("--tanpa-filter-asli hanya boleh dipakai bersama --tanpa-simpan-hdfs dan --dir-csv sementara")

    log_file = None
    if a.log:
        path = a.log if a.log.is_absolute() else ROOT / a.log
        path = path.resolve()
        if path == config.RESULTS_DIR.resolve() or config.RESULTS_DIR.resolve() in path.parents:
            p.error("Log tidak boleh ditulis ke results")
        path.parent.mkdir(parents=True, exist_ok=True)
        log_file = path.open("a", encoding="utf-8")

    def cetak(teks: str) -> None:
        print(teks, flush=True)
        if log_file:
            log_file.write(teks + "\n")
            log_file.flush()

    kode = 1
    spark = None
    try:
        try:
            validasi_akar(config.UAS_ROOT, "UAS_ROOT")
            validasi_akar(config.AGREGAT_ROOT, "AGREGAT_ROOT")
        except ValueError as e:
            cetak(f"[ GAGAL ] {e}")
            kode = 2
            return kode

        dir_csv = a.dir_csv if a.dir_csv else (config.RESULTS_DIR / "analitik")
        jalur_delta = config.jalur_skenario(a.skenario, "delta")
        versi_list = ["v0", "v5"] if a.versi == "semua" else [a.versi]

        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Performance Analyst")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python analitik/agregat.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")
        for name in ("analitik/agregat.py", "common/config.py", "common/kolom.py", "common/spark.py"):
            cetak(f"# SHA256 kode {name} {sha256_berkas(ROOT / name)}")
        cetak(f"# Sumber {jalur_delta} filter_asli={not a.tanpa_filter_asli}")
        cetak(f"# Tujuan_HDFS {'dilewati' if a.tanpa_simpan_hdfs else config.AGREGAT_ROOT}")
        cetak(f"# Tujuan_CSV {dir_csv}")

        from pyspark.sql import functions as F
        from common.spark import buat_spark, jalur_ada

        spark = buat_spark(f"T5-agregat-{a.skenario}-{a.versi}", delta=True)
        if not jalur_ada(spark, jalur_delta):
            cetak(f"[ GAGAL ] Tabel Delta tidak ditemukan di HDFS: {jalur_delta}")
            kode = 1
            return kode

        hasil_cek = []
        for label_v in versi_list:
            no_v = int(label_v[1:])
            df_sumber = spark.read.format("delta").option("versionAsOf", no_v).load(jalur_delta)
            peta_df = hitung_semua_versi(df_sumber, label_v, filter_asli=not a.tanpa_filter_asli)

            for kd in KODE_PER_VERSI:
                df_kd = peta_df[kd]
                if not a.tanpa_simpan_hdfs:
                    simpan_delta_versi(spark, df_kd, kd, label_v)
                    df_gabung = spark.read.format("delta").load(jalur_agregat(kd))
                    n_csv = tulis_csv_hasil(df_gabung, kd, dir_csv)
                else:
                    n_csv = tulis_csv_hasil(df_kd, kd, dir_csv)
                cetak(f"# {label_v} {kd}: ditulis {n_csv} baris ke {dir_csv / (kd + '.csv')}")

            # Pemeriksaan angka kunci langsung untuk v0
            if label_v == "v0":
                r_a1 = peta_df["a1"].agg(
                    F.count("*").alias("n"),
                    F.sum("jumlah").alias("kejadian"),
                    F.sum("korban").alias("korban"),
                ).first()
                n_kubus = peta_df["kubus"].count()
                n_ak = peta_df["akurasi"].count()
                r_b2 = peta_df["b2"].agg(F.sum("jumlah").alias("j")).first()
                hasil_cek.append((
                    "K2 total kejadian dan korban v0",
                    int(r_a1["kejadian"]) == JUMLAH_RECORD_DIHARAPKAN and int(r_a1["korban"]) == TOTAL_KORBAN_V0_ACUAN,
                    f"kejadian={r_a1['kejadian']} korban={r_a1['korban']}",
                ))
                hasil_cek.append((
                    "K2 jumlah baris a1, kubus, akurasi v0",
                    int(r_a1["n"]) == A1_V0_ACUAN and n_kubus == KUBUS_V0_ACUAN and n_ak == AKURASI_V0_ACUAN,
                    f"a1={r_a1['n']} kubus={n_kubus} akurasi={n_ak}",
                ))
                hasil_cek.append((
                    "K2 kejadian B2 2007 sampai 2017",
                    int(r_b2["j"]) == B2_JUMLAH_V0_ACUAN,
                    f"jumlah={r_b2['j']} target={B2_JUMLAH_V0_ACUAN}",
                ))

        if "v5" in versi_list:
            df_b3 = hitung_b3(spark, jalur_delta, filter_asli=not a.tanpa_filter_asli)
            if not a.tanpa_simpan_hdfs:
                simpan_delta_versi(spark, df_b3, "b3", "v5")
            n_b3 = tulis_csv_hasil(df_b3, "b3", dir_csv)
            cetak(f"# v5 b3: ditulis {n_b3} baris ke {dir_csv / 'b3.csv'}")
            peta_b3 = {r["ukuran"]: (int(r["nilai_v0"]), int(r["nilai_v5"])) for r in df_b3.collect()}
            hasil_cek.append((
                "K4 B3 negara_kosong dan test",
                peta_b3.get("negara_kosong") == (1562, 54) and peta_b3.get("test") == (90, 0),
                f"negara_kosong={peta_b3.get('negara_kosong')} test={peta_b3.get('test')}",
            ))

        for nama, ok, rincian in hasil_cek:
            cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} {nama}: {rincian}")

        kode = 0 if all(ok for _, ok, _ in hasil_cek) else 1
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        if spark is not None:
            spark.stop()
        cetak(f"KESIMPULAN T5: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
