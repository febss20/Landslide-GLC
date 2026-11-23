"""Revisi Delta Lake R1 sampai R5 lewat MERGE dengan pemangkasan partisi tahun (kartu T4b, Storage Engineer B).

Contoh perintah di container spark:
    docker compose exec -T spark python delta/revisi.py --skenario s1 --putaran semua --catat --log docs/bukti/uas/T4b_s1.log
    docker compose exec -T spark python delta/revisi.py --skenario s4 --putaran semua --varian terkumpul --tabel q5_terkumpul --catat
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

from benchmark import catat, ukuran
from common import config
from common.kolom import FAKTOR_SKENARIO, JUMLAH_RECORD_DIHARAPKAN
from scripts.data import revisi as t4a

NOMOR_PUTARAN = {"r1": 1, "r2": 2, "r3": 3, "r4": 4, "r5": 5}
TOTAL_KORBAN_V0_S1 = 31061
GLC_AWAL_S1 = 9379
R1_SISA_KOSONG_S1 = 54
TOP6_V5_S1 = [("US", 3605), ("IN", 1500), ("PH", 728), ("NP", 548), ("CN", 458), ("ID", 410)]


def urai_putaran(teks: str) -> list[str]:
    """Urai argumen --putaran menjadi daftar putaran terurut ('semua', satu putaran, atau daftar koma)."""
    if teks == "semua":
        return list(t4a.URUTAN_PUTARAN)
    bagian = [b.strip() for b in teks.split(",") if b.strip()]
    if not bagian:
        raise ValueError("Putaran tidak boleh kosong")
    for b in bagian:
        if b not in NOMOR_PUTARAN:
            raise ValueError(f"Putaran tidak dikenal: {b}")
    nomor = [NOMOR_PUTARAN[b] for b in bagian]
    if nomor != sorted(set(nomor)):
        raise ValueError(f"Daftar putaran harus unik dan berurutan naik: {teks}")
    return bagian


def jalur_tabel_delta(skenario: str, tabel: str, jalur_khusus: str | None = None) -> str:
    if jalur_khusus:
        return config.jalur_skenario(skenario, jalur_khusus.strip("/"))
    if tabel == "utama":
        return config.jalur_skenario(skenario, "delta")
    if tabel == "q5_terkumpul":
        return config.jalur_skenario(skenario, "q5_terkumpul/delta")
    raise ValueError(f"Tabel tidak dikenal: {tabel}")


def jalur_koreksi_putaran(skenario: str, putaran: str, varian: str, prefix_koreksi: str | None = None) -> str:
    if prefix_koreksi:
        return config.jalur_skenario(skenario, f"{prefix_koreksi.strip('/')}/{putaran}")
    if varian == "terkumpul" and putaran in t4a.PUTARAN_TERKUMPUL:
        return config.jalur_skenario(skenario, f"koreksi_terkumpul/{putaran}")
    return config.jalur_skenario(skenario, f"koreksi/{putaran}")


def boleh_catat_q5(putaran: str, varian: str) -> bool:
    """Untuk varian terkumpul, hanya R3 sampai R5 yang masuk q5.csv (R1 dan R2 adalah prasyarat)."""
    if varian == "tersebar":
        return True
    return putaran in t4a.PUTARAN_TERKUMPUL


def susun_kondisi_merge(tahun_list: list[int]) -> str:
    """Kondisi MERGE dengan literal tahun terurut untuk pemangkasan file Delta."""
    if not tahun_list:
        raise ValueError("Daftar tahun koreksi tidak boleh kosong")
    daftar = ", ".join(str(int(x)) for x in sorted(set(tahun_list)))
    return f"t.event_id = k.event_id AND t.tahun IN ({daftar})"


def validasi_opsi(varian: str, tabel: str) -> None:
    if varian == "terkumpul" and tabel == "utama":
        raise ValueError("Varian terkumpul dilarang dijalankan pada --tabel utama; gunakan --tabel q5_terkumpul")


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


def versi_terakhir_delta(spark, jalur: str) -> int:
    from delta.tables import DeltaTable

    baris = DeltaTable.forPath(spark, jalur).history(1).first()
    if baris is None:
        raise RuntimeError(f"Riwayat Delta kosong pada {jalur}")
    return int(baris["version"])


def jalankan_satu_putaran(
    spark,
    skenario: str,
    jalur_delta: str,
    putaran: str,
    varian: str,
    tabel: str,
    prefix_koreksi: str | None = None,
    catat_hasil: bool = False,
) -> dict:
    from delta.tables import DeltaTable
    from common.spark import jalur_ada

    no_putaran = NOMOR_PUTARAN[putaran]
    versi_kini = versi_terakhir_delta(spark, jalur_delta)
    if versi_kini != no_putaran - 1:
        raise PermissionError(
            f"Penolakan urutan putaran {putaran}: versi Delta saat ini v{versi_kini}, "
            f"harus v{no_putaran - 1} (mencegah putaran dobel atau lompat)"
        )

    uri_kor = jalur_koreksi_putaran(skenario, putaran, varian, prefix_koreksi=prefix_koreksi)
    if not jalur_ada(spark, uri_kor):
        raise FileNotFoundError(f"Tabel koreksi tidak ditemukan: {uri_kor}")

    koreksi = spark.read.parquet(uri_kor)
    kol_harapan = t4a.kolom_koreksi(putaran)
    if list(koreksi.columns) != kol_harapan:
        raise ValueError(f"Skema koreksi {putaran} tidak sesuai: {list(koreksi.columns)} != {kol_harapan}")

    baris_koreksi = int(koreksi.count())
    tahun_list = sorted(int(r["tahun"]) for r in koreksi.select("tahun").distinct().collect())
    kondisi = susun_kondisi_merge(tahun_list)
    kolom_ubah = [c for c in koreksi.columns if c not in ("event_id", "tahun")]

    mulai = time.perf_counter()
    (
        DeltaTable.forPath(spark, jalur_delta)
        .alias("t")
        .merge(koreksi.alias("k"), kondisi)
        .whenMatchedUpdate(set={c: f"k.{c}" for c in kolom_ubah})
        .execute()
    )
    detik = time.perf_counter() - mulai

    hist = DeltaTable.forPath(spark, jalur_delta).history(1).first()
    metrik = hist["operationMetrics"] or {}
    baris_diperbarui = int(metrik.get("numTargetRowsUpdated", 0))
    file_ditambah = int(metrik.get("numTargetFilesAdded", 0))
    file_dihapus = int(metrik.get("numTargetFilesRemoved", 0))
    versi_baru = int(hist["version"])

    row_ukuran = None
    if catat_hasil:
        if boleh_catat_q5(putaran, varian):
            catat.tambah_baris(
                "q5.csv",
                {
                    "waktu_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "skenario": skenario,
                    "storage": "delta",
                    "putaran": putaran,
                    "varian": varian,
                    "baris_koreksi": baris_koreksi,
                    "baris_diperbarui": baris_diperbarui,
                    "file_ditambah": file_ditambah,
                    "file_dihapus": file_dihapus,
                    "detik": detik,
                },
            )
        if tabel == "utama":
            row_ukuran = ukuran.ukur_hdfs(spark, skenario, "delta", putaran, jalur_tabel=jalur_delta)
            catat.tambah_baris("ukuran.csv", row_ukuran)

    return {
        "putaran": putaran,
        "versi_baru": versi_baru,
        "tahun_terkena": tahun_list,
        "baris_koreksi": baris_koreksi,
        "baris_diperbarui": baris_diperbarui,
        "file_ditambah": file_ditambah,
        "file_dihapus": file_dihapus,
        "detik": detik,
        "ukuran": row_ukuran,
    }


def verifikasi_v5_delta(
    spark,
    skenario: str,
    jalur_delta: str,
    varian: str,
    prefix_koreksi: str | None = None,
) -> list[tuple[str, bool, str]]:
    """Verifikasi K1, K3, K4, K5, K6, dan K7 pada Delta sesudah R5."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    hasil: list[tuple[str, bool, str]] = []
    f = FAKTOR_SKENARIO[skenario]

    # K1 dan K7: riwayat versi 0..5 (WRITE + 5 MERGE) dan tanpa VACUUM.
    hist_rows = (
        DeltaTable.forPath(spark, jalur_delta)
        .history()
        .select("version", "operation")
        .orderBy("version")
        .collect()
    )
    versi_list = [int(r["version"]) for r in hist_rows]
    op_list = [str(r["operation"]) for r in hist_rows]
    ada_vacuum = any("VACUUM" in op.upper() for op in op_list)
    hasil.append((
        "K1 riwayat versi 0 sampai 5 (WRITE lalu lima MERGE)",
        versi_list == [0, 1, 2, 3, 4, 5] and op_list == ["WRITE", "MERGE", "MERGE", "MERGE", "MERGE", "MERGE"],
        f"versi={versi_list} operasi={op_list}",
    ))
    hasil.append((
        "K7 riwayat tanpa operasi VACUUM",
        not ada_vacuum,
        f"ada_vacuum={ada_vacuum}",
    ))

    df_v0 = spark.read.format("delta").option("versionAsOf", 0).load(jalur_delta)
    df_v5 = spark.read.format("delta").load(jalur_delta)

    # K6: v0 tetap terbaca identik T3b.
    r_v0 = df_v0.agg(F.count("*").alias("n"), F.sum("fatality_count").alias("korban")).first()
    target_n = JUMLAH_RECORD_DIHARAPKAN * f
    target_k0 = TOTAL_KORBAN_V0_S1 * f
    hasil.append((
        "K6 versionAsOf 0 tetap terbaca utuh",
        int(r_v0["n"]) == target_n and int(r_v0["korban"]) == target_k0,
        f"baris_v0={r_v0['n']} (target {target_n}) korban_v0={r_v0['korban']} (target {target_k0})",
    ))

    # K3: R1 pada v5 (country_code null = 54 * f, top 6 cocok f * TOP6_V5_S1).
    n_null_cc = int(df_v5.filter(F.col("country_code").isNull()).count())
    top6_rows = (
        df_v5.filter(F.col("country_code").isNotNull())
        .groupBy("country_code")
        .count()
        .orderBy(F.desc("count"), F.asc("country_code"))
        .limit(6)
        .collect()
    )
    top6 = [(r["country_code"], int(r["count"])) for r in top6_rows]
    top6_target = [(kd, n * f) for kd, n in TOP6_V5_S1]
    hasil.append((
        "K3 R1 v5 sisa null dan enam negara terbanyak",
        n_null_cc == R1_SISA_KOSONG_S1 * f and top6 == top6_target,
        f"null_cc={n_null_cc} (target {R1_SISA_KOSONG_S1 * f}) top6={top6}",
    ))

    # K4: R2 pada v5 (test = 0, glc bertambah 90 * f).
    n_test = int(df_v5.filter(F.col("event_import_source") == "test").count())
    n_glc = int(df_v5.filter(F.col("event_import_source") == "glc").count())
    target_glc = (GLC_AWAL_S1 + t4a.R2_S1_ACUAN) * f
    hasil.append((
        "K4 R2 v5 tanpa test dan glc bertambah 90 x f",
        n_test == 0 and n_glc == target_glc,
        f"test={n_test} glc={n_glc} (target {target_glc})",
    ))

    # K5: R4 selisih total korban v5 - v0 sama dengan selisih pada baris koreksi R4 yang korbannya terisi di v0.
    r_v5 = df_v5.agg(F.count("*").alias("n"), F.sum("fatality_count").alias("korban")).first()
    selisih_aktual = int(r_v5["korban"]) - int(r_v0["korban"])
    uri_r4 = jalur_koreksi_putaran(skenario, "r4", varian, prefix_koreksi=prefix_koreksi)
    df_r4 = spark.read.parquet(uri_r4).select("event_id", F.col("fatality_count").alias("k_fat"))
    selisih_harapan_row = (
        df_r4.join(df_v0.select("event_id", F.col("fatality_count").alias("t_fat")), on="event_id", how="inner")
        .filter(F.col("t_fat").isNotNull())
        .agg(F.sum(F.col("k_fat") - F.col("t_fat")).alias("d"))
        .first()
    )
    selisih_harapan = int(selisih_harapan_row["d"] or 0)
    hasil.append((
        "K5 R4 selisih total korban v5 dikurangi v0 cocok",
        int(r_v5["n"]) == target_n and selisih_aktual == selisih_harapan,
        f"baris_v5={r_v5['n']} korban_v5={r_v5['korban']} selisih={selisih_aktual} harapan={selisih_harapan}",
    ))

    return hasil


def buat_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Terapkan revisi R1 sampai R5 pada Delta lewat MERGE (T4b).")
    p.add_argument("--skenario", required=True, choices=("s1", "s2", "s3", "s4"))
    p.add_argument("--putaran", default="semua", help="r1..r5, semua, atau daftar koma terurut (mis. r1,r2)")
    p.add_argument("--varian", choices=("tersebar", "terkumpul"), default="tersebar")
    p.add_argument("--tabel", choices=("utama", "q5_terkumpul"), default="utama")
    p.add_argument("--jalur-tabel", default=None, help="Override jalur relatif tabel Delta (khusus uji gagal)")
    p.add_argument("--prefix-koreksi", default=None, help="Override prefix folder koreksi (khusus uji gagal)")
    p.add_argument("--catat", action="store_true", help="Tulis results/q5.csv dan (untuk utama) results/ukuran.csv")
    p.add_argument("--log", type=Path, default=None, help="Jalur berkas log bukti (di luar results/)")
    return p


def main(argv: list[str] | None = None) -> int:
    a = buat_parser().parse_args(argv)
    try:
        validasi_jalur_log(a.log)
        t4a.validasi_akar(config.UAS_ROOT)
        validasi_opsi(a.varian, a.tabel)
        putaran_list = urai_putaran(a.putaran)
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
        jalur_delta = jalur_tabel_delta(a.skenario, a.tabel, a.jalur_tabel)
        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Storage Engineer B")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python delta/revisi.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")
        for name in ("delta/revisi.py", "common/config.py", "common/kolom.py", "common/spark.py"):
            cetak(f"# SHA256 kode {name} {sha256_berkas(ROOT / name)}")
        cetak(f"# Target {jalur_delta} varian={a.varian} tabel={a.tabel} putaran={','.join(putaran_list)} catat={a.catat}")

        from common.spark import buat_spark, jalur_ada

        spark = buat_spark(f"T4b-delta-revisi-{a.skenario}-{a.varian}", delta=True)
        if not jalur_ada(spark, jalur_delta):
            cetak(f"[ GAGAL ] Tabel Delta tidak ditemukan: {jalur_delta}")
            kode = 2
            return kode

        semua_cek: list[tuple[str, bool, str]] = []
        for putaran in putaran_list:
            try:
                info = jalankan_satu_putaran(
                    spark,
                    a.skenario,
                    jalur_delta,
                    putaran,
                    a.varian,
                    a.tabel,
                    prefix_koreksi=a.prefix_koreksi,
                    catat_hasil=a.catat,
                )
            except (PermissionError, FileNotFoundError) as e:
                cetak(f"[ GAGAL ] {e}")
                kode = 2
                return kode

            uk_teks = ""
            if info["ukuran"]:
                uk = info["ukuran"]
                uk_teks = (
                    f" u1_byte_total={uk['byte_total']} u1_byte_data={uk['byte_data']} "
                    f"u1_byte_log={uk['byte_log']} u1_files={uk['jumlah_file']} u1_rasio={uk['rasio_csv']}"
                )
            cetak(
                f"# {a.skenario} delta {putaran} ({a.varian}): v{info['versi_baru']} "
                f"tahun_kena={len(info['tahun_terkena'])} baris_koreksi={info['baris_koreksi']} "
                f"diperbarui={info['baris_diperbarui']} file+={info['file_ditambah']} "
                f"file-={info['file_dihapus']} detik={info['detik']:.3f}{uk_teks}"
            )

            target_kor = t4a.target_baris_putaran(a.skenario, putaran)
            ok_k2 = info["baris_koreksi"] == target_kor and info["baris_diperbarui"] == info["baris_koreksi"]
            semua_cek.append((
                f"K2 {putaran} baris diperbarui sama dengan koreksi T4a",
                ok_k2,
                f"koreksi={info['baris_koreksi']} diperbarui={info['baris_diperbarui']} target={target_kor}",
            ))
            ok_file = info["file_ditambah"] > 0 and info["file_dihapus"] > 0
            semua_cek.append((
                f"Q5-K3 {putaran} file ditambah dan dihapus positif",
                ok_file,
                f"file_ditambah={info['file_ditambah']} file_dihapus={info['file_dihapus']}",
            ))

        if versi_terakhir_delta(spark, jalur_delta) == 5:
            semua_cek.extend(
                verifikasi_v5_delta(spark, a.skenario, jalur_delta, a.varian, prefix_koreksi=a.prefix_koreksi)
            )

        for nama, ok, rincian in semua_cek:
            cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} {nama}: {rincian}")

        kode = 0 if all(ok for _, ok, _ in semua_cek) else 1
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        if spark is not None:
            spark.stop()
        cetak(f"KESIMPULAN T4b: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
