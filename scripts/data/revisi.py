"""Penghasil tabel koreksi R1 sampai R5 dari Delta v0 (kartu T4a, Data Collection Engineer).

Membaca Delta versionAsOf 0 untuk skenario S1 sampai S4 lalu menulis tabel koreksi Parquet
ke /glc/uas/s{n}/koreksi/r{i} (varian tersebar) atau /glc/uas/s{n}/koreksi_terkumpul/r{i}
(varian terkumpul, khusus R3 sampai R5 pada tahun=2010). Skema tabel koreksi hanya memuat
event_id, tahun, dan kolom yang diubah oleh putaran itu.
"""
import argparse
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common import config
from common.kolom import FAKTOR_SKENARIO, JUMLAH_RECORD_DIHARAPKAN

R_BUMI_KM = 6371.0088
BATAS_R1_KM_BAKU = 100.0
BENIH = {"r3": 3, "r4": 4, "r5": 5}
PERSEN_SIMULASI = {"r3": 1, "r4": 5, "r5": 10}
URUTAN_PUTARAN = ("r1", "r2", "r3", "r4", "r5")
PUTARAN_TERKUMPUL = ("r3", "r4", "r5")

KOLOM_UBAH = {
    "r1": ("country_code", "country_name"),
    "r2": ("event_import_source",),
    "r3": ("latitude", "longitude", "location_accuracy"),
    "r4": ("fatality_count", "injury_count"),
    "r5": ("landslide_trigger", "landslide_size"),
}

R1_S1_ACUAN = 1508
R1_S1_KOSONG_AWAL = 1562
R1_S1_SISA_KOSONG_ACUAN = 54
R1_S1_TOP5_ACUAN = [("US", 613), ("IN", 235), ("NP", 67), ("CA", 60), ("ID", 55)]
R2_S1_ACUAN = 90
TAHUN_TERKUMPUL = 2010


def hitung_jumlah_target(total_baris: int, persen: int) -> int:
    """Pembulatan baku kartu T4a: int(jumlah * persen / 100 + 0.5), bukan round Python."""
    if total_baris <= 0 or persen <= 0:
        raise ValueError(f"Masukan tidak valid: total={total_baris}, persen={persen}")
    return int(total_baris * persen / 100 + 0.5)


def target_baris_putaran(skenario: str, putaran: str) -> int:
    """Jumlah baris koreksi yang diharapkan untuk skenario dan putaran tertentu."""
    if skenario not in FAKTOR_SKENARIO:
        raise ValueError(f"Skenario tidak dikenal: {skenario}")
    if putaran not in URUTAN_PUTARAN:
        raise ValueError(f"Putaran tidak dikenal: {putaran}")
    f = FAKTOR_SKENARIO[skenario]
    total = JUMLAH_RECORD_DIHARAPKAN * f
    if putaran == "r1":
        return R1_S1_ACUAN * f
    if putaran == "r2":
        return R2_S1_ACUAN * f
    return hitung_jumlah_target(total, PERSEN_SIMULASI[putaran])


def daftar_putaran(putaran: str, varian: str) -> list[str]:
    """Tentukan daftar putaran yang dijalankan dan tolak kombinasi ilegal."""
    if varian not in ("tersebar", "terkumpul"):
        raise ValueError(f"Varian tidak dikenal: {varian}")
    if putaran == "semua":
        return list(PUTARAN_TERKUMPUL if varian == "terkumpul" else URUTAN_PUTARAN)
    if putaran not in URUTAN_PUTARAN:
        raise ValueError(f"Putaran tidak dikenal: {putaran}")
    if varian == "terkumpul" and putaran not in PUTARAN_TERKUMPUL:
        raise ValueError("Varian terkumpul hanya berlaku untuk putaran r3, r4, dan r5")
    return [putaran]


def kolom_koreksi(putaran: str) -> list[str]:
    """Urutan kolom skema tabel koreksi: event_id, tahun, lalu kolom yang diubah."""
    if putaran not in KOLOM_UBAH:
        raise ValueError(f"Putaran tidak dikenal: {putaran}")
    return ["event_id", "tahun", *KOLOM_UBAH[putaran]]


def prefix_koreksi(varian: str, prefix_khusus: str | None = None) -> str:
    """Nama folder relatif di dalam skenario HDFS untuk tabel koreksi."""
    if prefix_khusus:
        return prefix_khusus.strip("/")
    return "koreksi_terkumpul" if varian == "terkumpul" else "koreksi"


def validasi_akar(akar: str) -> None:
    """Tolak akar yang mengarah ke jalur data UTS."""
    bersih = akar.rstrip("/")
    terlarang = ("/glc/raw", "/glc/delta", "/glc/parquet")
    if not bersih.startswith("/glc/") or any(bersih == t or bersih.startswith(t + "/") for t in terlarang):
        raise ValueError(f"UAS_ROOT tidak valid atau menyentuh jalur UTS: {akar}")


def validasi_jalur_log(jalur_log: Path | None) -> None:
    """Log bukti tidak boleh ditulis ke dalam folder results/."""
    if jalur_log is None:
        return
    tujuan = jalur_log.resolve()
    try:
        tujuan.relative_to(config.RESULTS_DIR.resolve())
    except ValueError:
        return
    raise ValueError(f"Log bukti tidak boleh ditulis ke results/: {jalur_log}")


def sha256_berkas(jalur: Path) -> str:
    h = hashlib.sha256()
    with jalur.open("rb") as f:
        for blok in iter(lambda: f.read(65536), b""):
            h.update(blok)
    return h.hexdigest()


def kepala_komit() -> str:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True, stderr=subprocess.DEVNULL
        ).strip()
    except Exception:
        return "tidak tersedia di container"


def pilih_baris_simulasi(df, putaran: str, persen: int, varian: str):
    """Pemilihan baris deterministik R3 sampai R5 memakai xxhash64 dan urutan (h, event_id)."""
    from pyspark.sql import functions as F

    total = df.count()
    n = hitung_jumlah_target(total, persen)
    sumber = df.filter(F.col("tahun") == TAHUN_TERKUMPUL) if varian == "terkumpul" else df
    return (
        sumber.withColumn("h", F.xxhash64(F.col("event_id"), F.lit(BENIH[putaran])))
        .orderBy("h", "event_id")
        .limit(n)
        .drop("h")
    )


def hitung_r1_s1(df_v0, batas_km: float = BATAS_R1_KM_BAKU):
    """Hitung tabel koreksi R1 pada S1 lewat jarak haversine paling jauh batas_km."""
    from pyspark.sql import Window, functions as F

    kosong = df_v0.filter(F.col("country_code").isNull())
    bernegara = df_v0.filter(F.col("country_code").isNotNull())
    a = kosong.select(
        "event_id",
        "tahun",
        F.radians("latitude").alias("la1"),
        F.radians("longitude").alias("lo1"),
    )
    b = bernegara.select(
        F.col("event_id").alias("eid2"),
        "country_code",
        "country_name",
        F.radians("latitude").alias("la2"),
        F.radians("longitude").alias("lo2"),
    )
    h = (
        F.sin((F.col("la2") - F.col("la1")) / 2) ** 2
        + F.cos("la1") * F.cos("la2") * F.sin((F.col("lo2") - F.col("lo1")) / 2) ** 2
    )
    pasangan = a.crossJoin(b).withColumn(
        "km", 2 * F.lit(R_BUMI_KM) * F.asin(F.sqrt(F.least(F.lit(1.0), h)))
    )
    w = Window.partitionBy("event_id").orderBy("km", "eid2")
    return (
        pasangan.withColumn("urut", F.row_number().over(w))
        .filter(F.col("urut") == 1)
        .filter(F.col("km") <= F.lit(float(batas_km)))
        .select("event_id", "tahun", "country_code", "country_name")
    )


def hitung_r1_skenario(spark, df_v0, skenario: str, batas_km: float = BATAS_R1_KM_BAKU, prefix_s1: str = "koreksi"):
    """Hitung R1 untuk S1 lewat haversine, dan S2 sampai S4 lewat join source_event_id ke R1 S1."""
    from pyspark.sql import functions as F
    from common.spark import jalur_ada

    if skenario == "s1":
        return hitung_r1_s1(df_v0, batas_km=batas_km)

    jalur_r1_s1 = config.jalur_skenario("s1", f"{prefix_s1}/r1")
    if not jalur_ada(spark, jalur_r1_s1):
        raise FileNotFoundError(
            f"Tabel koreksi R1 S1 belum ditemukan di {jalur_r1_s1}. Jalankan --skenario s1 terlebih dulu."
        )
    r1_s1 = spark.read.parquet(jalur_r1_s1).select(
        F.col("event_id").alias("s1_eid"),
        F.col("country_code"),
        F.col("country_name"),
    )
    return (
        df_v0.select("event_id", "tahun", "source_event_id")
        .join(F.broadcast(r1_s1), F.col("source_event_id") == F.col("s1_eid"), "inner")
        .select("event_id", "tahun", "country_code", "country_name")
    )


def hitung_koreksi_putaran(
    spark,
    df_v0,
    skenario: str,
    putaran: str,
    varian: str,
    batas_km: float = BATAS_R1_KM_BAKU,
    prefix_s1: str = "koreksi",
):
    """Bangun DataFrame koreksi untuk satu putaran sesuai kontrak skema T4a."""
    from pyspark.sql import functions as F

    if putaran == "r1":
        return hitung_r1_skenario(spark, df_v0, skenario, batas_km=batas_km, prefix_s1=prefix_s1)

    if putaran == "r2":
        return (
            df_v0.filter(F.col("event_import_source") == "test")
            .select("event_id", "tahun", F.lit("glc").cast("string").alias("event_import_source"))
        )

    terpilih = pilih_baris_simulasi(df_v0, putaran, PERSEN_SIMULASI[putaran], varian)

    if putaran == "r3":
        lat_baru = F.when(
            F.col("latitude") + F.lit(0.001) > F.lit(90.0),
            F.col("latitude") - F.lit(0.001),
        ).otherwise(F.col("latitude") + F.lit(0.001))
        lon_baru = F.when(
            F.col("longitude") + F.lit(0.001) > F.lit(180.0),
            F.col("longitude") - F.lit(0.001),
        ).otherwise(F.col("longitude") + F.lit(0.001))
        return terpilih.select(
            "event_id",
            "tahun",
            lat_baru.cast("double").alias("latitude"),
            lon_baru.cast("double").alias("longitude"),
            F.lit("exact").cast("string").alias("location_accuracy"),
        )

    if putaran == "r4":
        fat_baru = (
            F.when(F.col("fatality_count").isNull(), F.lit(0))
            .otherwise(F.col("fatality_count") + F.lit(1))
            .cast("int")
        )
        inj_baru = (
            F.when(F.col("injury_count").isNull(), F.lit(0))
            .otherwise(F.col("injury_count") + F.lit(1))
            .cast("int")
        )
        return terpilih.select(
            "event_id",
            "tahun",
            fat_baru.alias("fatality_count"),
            inj_baru.alias("injury_count"),
        )

    if putaran == "r5":
        trig_baru = (
            F.when(F.col("landslide_trigger") == "unknown", F.lit("rain"))
            .otherwise(F.lit("unknown"))
            .cast("string")
        )
        size_baru = (
            F.when(F.col("landslide_size") == "unknown", F.lit("medium"))
            .otherwise(F.lit("unknown"))
            .cast("string")
        )
        return terpilih.select(
            "event_id",
            "tahun",
            trig_baru.alias("landslide_trigger"),
            size_baru.alias("landslide_size"),
        )

    raise ValueError(f"Putaran tidak dikenal: {putaran}")


def verifikasi_koreksi(
    df_v0,
    df_kor,
    skenario: str,
    putaran: str,
    varian: str,
    df_ulang=None,
) -> list[tuple[str, bool, str]]:
    """Jalankan kriteria terima K1 sampai K11 terhadap tabel koreksi yang dibaca balik dari Parquet."""
    from functools import reduce
    from pyspark.sql import functions as F

    hasil: list[tuple[str, bool, str]] = []
    kol_harapan = kolom_koreksi(putaran)
    kol_ubah = list(KOLOM_UBAH[putaran])

    # Pemeriksaan skema tabel koreksi hanya memuat event_id, tahun, dan kolom diubah.
    hasil.append((
        f"{putaran} skema kolom koreksi",
        list(df_kor.columns) == kol_harapan,
        f"terbaca={list(df_kor.columns)} target={kol_harapan}",
    ))

    # K1 sampai K5: jumlah baris koreksi.
    n_kor = df_kor.count()
    n_target = target_baris_putaran(skenario, putaran)
    no_k = {"r1": "K1", "r2": "K2", "r3": "K3", "r4": "K4", "r5": "K5"}[putaran]
    hasil.append((
        f"{no_k} jumlah baris {putaran} ({varian})",
        n_kor == n_target,
        f"terbaca={n_kor} target={n_target}",
    ))

    # K6 dan K7 khusus R1 S1.
    if putaran == "r1" and skenario == "s1":
        top5_rows = (
            df_kor.groupBy("country_code")
            .count()
            .orderBy(F.desc("count"), F.asc("country_code"))
            .limit(5)
            .collect()
        )
        top5 = [(r["country_code"], int(r["count"])) for r in top5_rows]
        hasil.append((
            "K6 R1 S1 lima negara pengisi terbanyak",
            top5 == R1_S1_TOP5_ACUAN,
            f"terbaca={top5} target={R1_S1_TOP5_ACUAN}",
        ))
        n_kosong_awal = df_v0.filter(F.col("country_code").isNull()).count()
        sisa_kosong = n_kosong_awal - n_kor
        hasil.append((
            "K7 R1 S1 sisa negara kosong sesudah R1",
            n_kosong_awal == R1_S1_KOSONG_AWAL and sisa_kosong == R1_S1_SISA_KOSONG_ACUAN,
            f"awal={n_kosong_awal} terisi={n_kor} sisa={sisa_kosong} target={R1_S1_SISA_KOSONG_ACUAN}",
        ))

    # K9: event_id unik dan seluruhnya ada di Delta v0.
    n_unik = df_kor.select("event_id").distinct().count()
    n_hilang = df_kor.select("event_id").join(df_v0.select("event_id"), "event_id", "left_anti").count()
    hasil.append((
        f"K9 {putaran} event_id unik dan ada di Delta v0",
        n_unik == n_kor and n_hilang == 0,
        f"baris={n_kor} unik={n_unik} tidak_di_v0={n_hilang}",
    ))

    # K8: setiap baris koreksi benar-benar mengubah minimal satu kolom (serta tahun cocok v0).
    gabung = df_kor.alias("k").join(
        df_v0.select("event_id", "tahun", *kol_ubah).alias("t"),
        on="event_id",
        how="inner",
    )
    beda_kolom = [~F.col(f"k.{c}").eqNullSafe(F.col(f"t.{c}")) for c in kol_ubah]
    kondisi_berubah = reduce(lambda x, y: x | y, beda_kolom)
    n_tidak_berubah = gabung.filter(~kondisi_berubah).count()
    n_tahun_beda = gabung.filter(F.col("k.tahun") != F.col("t.tahun")).count()
    hasil.append((
        f"K8 {putaran} setiap baris mengubah nilai dan tahun cocok v0",
        n_tidak_berubah == 0 and n_tahun_beda == 0 and gabung.count() == n_kor,
        f"tidak_berubah={n_tidak_berubah} tahun_beda={n_tahun_beda}",
    ))

    # K10: varian terkumpul seluruhnya berada di tahun = 2010.
    if varian == "terkumpul":
        n_luar_2010 = df_kor.filter(F.col("tahun") != TAHUN_TERKUMPUL).count()
        hasil.append((
            f"K10 {putaran} terkumpul seluruhnya pada tahun 2010",
            n_luar_2010 == 0 and n_kor == n_target,
            f"luar_2010={n_luar_2010} baris={n_kor} target={n_target}",
        ))

    # K11: deterministik (himpunan event_id sama pada perhitungan ulang).
    if df_ulang is not None:
        a = df_kor.select("event_id")
        b = df_ulang.select("event_id")
        sel_ab = a.exceptAll(b).count()
        sel_ba = b.exceptAll(a).count()
        hasil.append((
            f"K11 {putaran} deterministik himpunan event_id sama",
            sel_ab == 0 and sel_ba == 0,
            f"kor_minus_ulang={sel_ab} ulang_minus_kor={sel_ba}",
        ))

    return hasil


def ambil_contoh_sebelum_sesudah(df_v0, df_kor, putaran: str, n: int = 3) -> list[dict]:
    """Ambil n contoh baris deterministik (urut event_id naik) sebelum dan sesudah revisi."""
    kol_ubah = list(KOLOM_UBAH[putaran])
    sampel_kor = df_kor.orderBy("event_id").limit(n)
    gabung = (
        sampel_kor.alias("k")
        .join(df_v0.select("event_id", "tahun", *kol_ubah).alias("t"), on="event_id", how="inner")
        .orderBy("event_id")
    )
    select_exprs = [gabung["k.event_id"].alias("event_id"), gabung["k.tahun"].alias("tahun")]
    for c in kol_ubah:
        select_exprs.append(gabung[f"t.{c}"].alias(f"{c}_v0"))
        select_exprs.append(gabung[f"k.{c}"].alias(f"{c}_baru"))
    return [r.asDict() for r in gabung.select(*select_exprs).collect()]


def periksa_dokumen_hasil_revisi(jalur_doc: Path) -> list[tuple[str, bool, str]]:
    """Periksa K12: docs/hasil-revisi.md memuat seluruh angka K1 sampai K7 dan contoh 3 baris per putaran."""
    hasil: list[tuple[str, bool, str]] = []
    if not jalur_doc.exists():
        return [("K12 keberadaan docs/hasil-revisi.md", False, f"tidak ditemukan: {jalur_doc}")]
    teks = jalur_doc.read_text(encoding="utf-8")

    # Cek seluruh 20 angka target K1 sampai K5 dalam format ribuan titik atau tanpa titik.
    hilang = []
    for sk in ("s1", "s2", "s3", "s4"):
        for p in URUTAN_PUTARAN:
            val = target_baris_putaran(sk, p)
            fmt_titik = f"{val:,}".replace(",", ".")
            if fmt_titik not in teks and str(val) not in teks:
                hilang.append(f"{sk}-{p}={fmt_titik}")
    hasil.append((
        "K12 angka K1 sampai K5 untuk S1 sampai S4 ada di dokumen",
        len(hilang) == 0,
        f"hilang={hilang}",
    ))

    # Cek angka R1 S1 K6 dan K7 serta keterangan inferensi dan simulasi (D33).
    teks_kecil = teks.lower()
    wajib_teks = ["613", "235", "67", "60", "55", "54", "inferensi", "simulasi"]
    kurang_teks = [w for w in wajib_teks if w not in teks_kecil]
    hasil.append((
        "K12 angka R1 S1 (K6, K7) serta batas inferensi dan simulasi",
        len(kurang_teks) == 0,
        f"kurang={kurang_teks}",
    ))

    # Cek keberadaan bagian R1 sampai R5.
    kurang_putaran = [p.upper() for p in URUTAN_PUTARAN if f"### {p.upper()}" not in teks and f"## {p.upper()}" not in teks]
    hasil.append((
        "K12 bagian rincian dan contoh untuk R1 sampai R5",
        len(kurang_putaran) == 0,
        f"bagian_hilang={kurang_putaran}",
    ))
    return hasil


def buat_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Buat tabel koreksi Parquet R1 sampai R5 dari Delta v0 (T4a).")
    p.add_argument("--skenario", choices=("s1", "s2", "s3", "s4"), help="Skenario target")
    p.add_argument(
        "--putaran",
        choices=("r1", "r2", "r3", "r4", "r5", "semua"),
        default="semua",
        help="Putaran koreksi yang dijalankan",
    )
    p.add_argument(
        "--varian",
        choices=("tersebar", "terkumpul"),
        default="tersebar",
        help="Varian pemilihan baris R3 sampai R5",
    )
    p.add_argument(
        "--batas-r1-km",
        type=float,
        default=BATAS_R1_KM_BAKU,
        help="Batas jarak haversine R1 dalam km (bawaan 100.0; nilai lain hanya untuk uji gagal)",
    )
    p.add_argument(
        "--tujuan-prefix",
        default=None,
        help="Override folder tujuan relatif di dalam skenario HDFS (khusus uji gagal sementara)",
    )
    p.add_argument(
        "--cek-deterministik",
        action="store_true",
        help="Hitung ulang pilihan putaran untuk memverifikasi K11 himpunan event_id identik",
    )
    p.add_argument(
        "--cetak-contoh",
        action="store_true",
        help="Cetak 3 baris contoh sebelum dan sesudah per putaran untuk docs/hasil-revisi.md",
    )
    p.add_argument(
        "--periksa-dokumen",
        action="store_true",
        help="Hanya periksa K12 pada docs/hasil-revisi.md tanpa menjalankan Spark",
    )
    p.add_argument("--log", type=Path, default=None, help="Jalur berkas log bukti (di luar results/)")
    return p


def main(argv: list[str] | None = None) -> int:
    a = buat_parser().parse_args(argv)
    try:
        validasi_jalur_log(a.log)
    except ValueError as e:
        print(f"[ GAGAL ] {e}", file=sys.stderr)
        return 2

    log_file = None
    if a.log:
        a.log.parent.mkdir(parents=True, exist_ok=True)
        log_file = a.log.open("w", encoding="utf-8", newline="\n")

    def cetak(baris: str) -> None:
        print(baris)
        if log_file:
            log_file.write(baris + "\n")

    kode = 1
    spark = None
    try:
        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Data Collection Engineer")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python scripts/data/revisi.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")
        for name in ("scripts/data/revisi.py", "common/config.py", "common/kolom.py", "common/spark.py"):
            cetak(f"# SHA256 kode {name} {sha256_berkas(ROOT / name)}")

        if a.periksa_dokumen:
            cek_doc = periksa_dokumen_hasil_revisi(ROOT / "docs" / "hasil-revisi.md")
            for nama, ok, rincian in cek_doc:
                cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {rincian}")
            kode = 0 if all(ok for _, ok, _ in cek_doc) else 1
            return kode

        if not a.skenario:
            cetak("[ GAGAL ] Argumen --skenario wajib diisi kecuali memakai --periksa-dokumen")
            kode = 2
            return kode

        try:
            validasi_akar(config.UAS_ROOT)
            putaran_list = daftar_putaran(a.putaran, a.varian)
        except ValueError as e:
            cetak(f"[ GAGAL ] {e}")
            kode = 2
            return kode

        jalur_delta = config.jalur_skenario(a.skenario, "delta")
        pref = prefix_koreksi(a.varian, a.tujuan_prefix)
        cetak(f"# Sumber {jalur_delta} versionAsOf=0")
        cetak(f"# Varian={a.varian} prefix_tujuan={pref} putaran={','.join(putaran_list)} batas_r1_km={a.batas_r1_km}")

        from common.spark import buat_spark, hapus_jalur, jalur_ada

        spark = buat_spark(f"T4a-revisi-{a.skenario}-{a.varian}", delta=True)
        if not jalur_ada(spark, jalur_delta):
            cetak(f"[ GAGAL ] Tabel Delta v0 tidak ditemukan: {jalur_delta}")
            kode = 2
            return kode

        df_v0 = spark.read.format("delta").option("versionAsOf", 0).load(jalur_delta)
        total_v0 = df_v0.count()
        cetak(f"# Delta v0 {a.skenario}: total_baris={total_v0}")

        semua_cek: list[tuple[str, bool, str]] = []
        for putaran in putaran_list:
            jalur_tujuan = config.jalur_skenario(a.skenario, f"{pref}/{putaran}")
            try:
                df_kor = hitung_koreksi_putaran(
                    spark,
                    df_v0,
                    a.skenario,
                    putaran,
                    a.varian,
                    batas_km=a.batas_r1_km,
                    prefix_s1="koreksi",
                )
            except FileNotFoundError as e:
                cetak(f"[ GAGAL ] {e}")
                kode = 2
                return kode

            df_kor.write.mode("overwrite").parquet(jalur_tujuan)
            df_baca = spark.read.parquet(jalur_tujuan)

            jalur_det = None
            df_ulang = None
            try:
                if a.cek_deterministik:
                    jalur_det = config.jalur_skenario(a.skenario, f"{pref}_cek_det/{putaran}")
                    df_hitung_ulang = hitung_koreksi_putaran(
                        spark,
                        df_v0,
                        a.skenario,
                        putaran,
                        a.varian,
                        batas_km=a.batas_r1_km,
                        prefix_s1="koreksi",
                    )
                    df_hitung_ulang.select("event_id").write.mode("overwrite").parquet(jalur_det)
                    df_ulang = spark.read.parquet(jalur_det)

                cek_p = verifikasi_koreksi(df_v0, df_baca, a.skenario, putaran, a.varian, df_ulang=df_ulang)
                semua_cek.extend(cek_p)
                cetak(f"# Tulis {putaran} ke {jalur_tujuan}: baris={df_baca.count()}")

                if a.cetak_contoh:
                    contoh = ambil_contoh_sebelum_sesudah(df_v0, df_baca, putaran, n=3)
                    for baris in contoh:
                        cetak(f"# CONTOH {a.skenario} {putaran}: {baris}")
            finally:
                if jalur_det:
                    hapus_jalur(spark, config.jalur_skenario(a.skenario, f"{pref}_cek_det"))

        for nama, ok, rincian in semua_cek:
            cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} {nama}: {rincian}")

        kode = 0 if all(ok for _, ok, _ in semua_cek) else 1
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        if spark is not None:
            spark.stop()
        cetak(f"KESIMPULAN T4a: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
