"""Muat CSV bersih skenario UAS ke Parquet Snappy berpartisi tahun dengan pencatatan L1 (T3c, Performance Analyst).

Jalankan dari akar repositori di container spark:
    docker compose exec -T spark python parquet/muat_skenario.py --skenario s1 --ulangan 3 --catat --log docs/bukti/uas/T3c_s1.log

Kode keluar: 0 lulus, 1 gagal, 2 ditolak karena tabel sudah ada tanpa --muat-ulang.
"""
import argparse
import ast
import csv
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import shutil
import subprocess
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common import config
from common.kolom import FAKTOR_SKENARIO, JUMLAH_RECORD_DIHARAPKAN, KOLOM_BERSIH, KOLOM_TAHUN

# Angka acuan dari rencana implementasi bagian 2.1 dan Lampiran B.
TOTAL_KORBAN_ASLI_ACUAN = 31061
JUMLAH_TAHUN_ACUAN = 21


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


def validasi_uas_root(uas_root: str) -> None:
    root = PurePosixPath(uas_root)
    if (
        not root.is_absolute()
        or len(root.parts) < 3
        or ".." in root.parts
        or "\\" in uas_root
        or ":" in uas_root
        or root.parts[1] != "glc"
        or root.parts[2] in ("raw", "delta", "parquet")
    ):
        raise ValueError("UAS_ROOT harus jalur absolut di bawah /glc dan terpisah dari UTS")


def selesaikan_tujuan(skenario: str, tujuan: str) -> str:
    validasi_uas_root(config.UAS_ROOT)
    if tujuan == "parquet":
        return config.jalur_skenario(skenario, "parquet")
    if tujuan == "q5_terkumpul":
        return config.jalur_skenario(skenario, "q5_terkumpul/parquet")
    return config.jalur_skenario(skenario, tujuan)


def parse_fsck(teks: str) -> dict:
    def angka(pola: str):
        m = re.search(pola, teks)
        return int(m.group(1)) if m else None

    return {
        "healthy": "Status: HEALTHY" in teks,
        "total_files": angka(r"Total files:\s+(\d+)"),
        "under_replicated": angka(r"Under-replicated blocks:\s+(\d+)"),
        "missing_blocks": angka(r"Missing blocks:\s+(\d+)"),
        "corrupt_blocks": angka(r"Corrupt blocks:\s+(\d+)"),
    }


def periksa_replikasi_hdfs(uri: str, timeout: float = 30.0) -> tuple[bool, str]:
    parsed = urllib.parse.urlparse(uri)
    hdfs_path = parsed.path
    host = parsed.hostname or urllib.parse.urlparse(config.HDFS_URI).hostname or "namenode"
    port = os.getenv("HDFS_WEB_PORT", "9870")
    url = f"http://{host}:{port}/fsck?ugi=hadoop&path={urllib.parse.quote(hdfs_path)}"
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        teks = resp.read().decode("utf-8", errors="replace")
    info = parse_fsck(teks)
    ok = (
        info["healthy"]
        and (info["total_files"] or 0) > 0
        and info["under_replicated"] == 0
        and info["missing_blocks"] == 0
        and info["corrupt_blocks"] == 0
    )
    rincian = (
        f"healthy={info['healthy']} files={info['total_files']} "
        f"under_replicated={info['under_replicated']} missing={info['missing_blocks']} "
        f"corrupt={info['corrupt_blocks']}"
    )
    return ok, rincian


def hitung_direktori_partisi(spark, jalur: str) -> int:
    from common.spark import _sistem_berkas
    fs, p = _sistem_berkas(spark, jalur)
    if not fs.exists(p):
        return 0
    return sum(1 for st in fs.listStatus(p) if st.isDirectory() and st.getPath().getName().startswith(f"{KOLOM_TAHUN}="))


def periksa_skema_parquet(schema_tabel, schema_acuan) -> tuple[bool, str]:
    """Spark menempatkan kolom partisi di akhir saat membaca Parquet, jadi periksa nama, tipe, dan urutan kolom non-partisi."""
    aktual = [(f.name, f.dataType.simpleString()) for f in schema_tabel.fields]
    acuan = [(f.name, f.dataType.simpleString()) for f in schema_acuan.fields]
    non_partisi_aktual = [x for x in aktual if x[0] != KOLOM_TAHUN]
    non_partisi_acuan = [x for x in acuan if x[0] != KOLOM_TAHUN]
    cocok = set(aktual) == set(acuan) and len(aktual) == len(acuan) and non_partisi_aktual == non_partisi_acuan
    if cocok:
        return True, f"{len(aktual)} kolom cocok nama dan tipe, partisi={KOLOM_TAHUN}"
    return False, f"aktual={aktual} acuan={acuan}"


def periksa_satu_bacaan(berkas_list: list[Path]) -> tuple[bool, str]:
    """Pastikan pemuat Delta dan Parquet memanggil baca_csv_bersih dan tidak membaca teks CSV langsung (C24)."""
    temuan = []
    for berkas in berkas_list:
        if not berkas.is_file():
            temuan.append(f"{berkas.name}: tidak ditemukan")
            continue
        pohon = ast.parse(berkas.read_text(encoding="utf-8"), filename=str(berkas))
        impor_bersih = False
        panggil_bersih = False
        baca_langsung = False
        for node in ast.walk(pohon):
            if isinstance(node, ast.ImportFrom) and node.module == "common.baca_csv":
                if any(al.name == "baca_csv_bersih" for al in node.names):
                    impor_bersih = True
            elif isinstance(node, ast.Call):
                fn = node.func
                if isinstance(fn, ast.Name) and fn.id == "baca_csv_bersih":
                    panggil_bersih = True
                elif isinstance(fn, ast.Attribute) and fn.attr == "baca_csv_bersih":
                    panggil_bersih = True
                elif isinstance(fn, ast.Attribute) and fn.attr == "csv":
                    baca_langsung = True
                elif isinstance(fn, ast.Attribute) and fn.attr == "format":
                    if node.args and isinstance(node.args[0], ast.Constant) and str(node.args[0].value).lower() == "csv":
                        baca_langsung = True
        if not (impor_bersih and panggil_bersih) or baca_langsung:
            temuan.append(f"{berkas.name}: impor={impor_bersih} panggil={panggil_bersih} langsung={baca_langsung}")
    if not temuan:
        return True, "delta/muat_skenario.py dan parquet/muat_skenario.py memakai baca_csv_bersih"
    return False, ", ".join(temuan)


def periksa_load_csv(load_csv: Path, skenario: str, storage: str, baris_diharapkan: int, ulangan_minimal: int) -> tuple[bool, str]:
    if not load_csv.is_file():
        return False, f"berkas tidak ada: {load_csv}"
    with load_csv.open(encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    cocok = [
        r for r in rows
        if r.get("skenario") == skenario and r.get("storage") == storage and r.get("versi_sumber") == "csv"
    ]
    ok_baris = all(int(r["baris"]) == baris_diharapkan for r in cocok)
    ok_detik = all(float(r["detik"]) > 0 for r in cocok)
    ok = len(cocok) >= ulangan_minimal and ok_baris and ok_detik
    return ok, f"baris_sesuai={len(cocok)} minimal={ulangan_minimal} baris_cocok={ok_baris} detik_positif={ok_detik}"


def verifikasi_parquet(spark, skenario: str, jalur_tujuan: str, jalur_csv_acuan: str, jalur_delta: str) -> list[tuple[str, bool, str]]:
    from pyspark.sql import functions as F
    from common.baca_csv import SKEMA_BERSIH, baca_csv_bersih
    from common.spark import jalur_ada

    faktor = FAKTOR_SKENARIO[skenario]
    target_baris = JUMLAH_RECORD_DIHARAPKAN * faktor
    target_korban = TOTAL_KORBAN_ASLI_ACUAN * faktor

    tabel = spark.read.parquet(jalur_tujuan)
    ringkas = tabel.agg(
        F.count("*").alias("baris"),
        F.sum("fatality_count").alias("total_korban"),
        F.sum(F.when(~F.col("is_synthetic"), 1).otherwise(0)).alias("baris_asli"),
        F.sum(F.when(~F.col("is_synthetic"), F.col("fatality_count")).otherwise(0)).alias("korban_asli"),
        F.countDistinct(KOLOM_TAHUN).alias("jumlah_tahun"),
    ).first()

    baris = int(ringkas["baris"] or 0)
    total_korban = int(ringkas["total_korban"] or 0)
    baris_asli = int(ringkas["baris_asli"] or 0)
    korban_asli = int(ringkas["korban_asli"] or 0)
    jumlah_tahun = int(ringkas["jumlah_tahun"] or 0)

    hasil = []
    hasil.append(("K1 jumlah baris", baris == target_baris, f"terbaca={baris} target={target_baris}"))

    ok_skema, ket_skema = periksa_skema_parquet(tabel.schema, SKEMA_BERSIH)
    hasil.append(("K3 skema 23 kolom", ok_skema, ket_skema))

    dir_partisi = hitung_direktori_partisi(spark, jalur_tujuan)
    hasil.append((
        "K4 partisi 21 tahun",
        jumlah_tahun == JUMLAH_TAHUN_ACUAN and dir_partisi == JUMLAH_TAHUN_ACUAN,
        f"distinct_tahun={jumlah_tahun} folder_partisi={dir_partisi}",
    ))

    t_sel = tabel.select(*KOLOM_BERSIH)
    csv_df = baca_csv_bersih(spark, jalur_csv_acuan).select(*KOLOM_BERSIH)
    diff_t_c = t_sel.exceptAll(csv_df).count()
    diff_c_t = csv_df.exceptAll(t_sel).count()
    hasil.append((
        "K5 isi sama dengan CSV sumber",
        diff_t_c == 0 and diff_c_t == 0,
        f"tabel_minus_csv={diff_t_c} csv_minus_tabel={diff_c_t}",
    ))

    hasil.append((
        "K6 baris asli",
        baris_asli == JUMLAH_RECORD_DIHARAPKAN and korban_asli == TOTAL_KORBAN_ASLI_ACUAN,
        f"baris_asli={baris_asli} korban_asli={korban_asli}",
    ))

    hasil.append((
        "K7 total korban",
        total_korban == target_korban,
        f"terbaca={total_korban} target={target_korban}",
    ))

    ok_rep, ket_rep = periksa_replikasi_hdfs(jalur_tujuan)
    hasil.append(("K8 replikasi HDFS", ok_rep, ket_rep))

    if not jalur_ada(spark, jalur_delta):
        hasil.append(("K10 sama dengan Delta v0", False, f"tabel Delta tidak ditemukan: {jalur_delta}"))
    else:
        delta_df = spark.read.format("delta").option("versionAsOf", 0).load(jalur_delta).select(*KOLOM_BERSIH)
        diff_p_d = t_sel.exceptAll(delta_df).count()
        diff_d_p = delta_df.exceptAll(t_sel).count()
        hasil.append((
            "K10 sama dengan Delta v0",
            diff_p_d == 0 and diff_d_p == 0,
            f"parquet_minus_delta={diff_p_d} delta_minus_parquet={diff_d_p}",
        ))

    ok_k11, ket_k11 = periksa_satu_bacaan([ROOT / "delta" / "muat_skenario.py", ROOT / "parquet" / "muat_skenario.py"])
    hasil.append(("K11 satu bacaan bersama", ok_k11, ket_k11))
    return hasil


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
    p = argparse.ArgumentParser(description="Muat CSV bersih skenario UAS ke Parquet Snappy berpartisi tahun.")
    p.add_argument("--skenario", choices=list(FAKTOR_SKENARIO), required=True)
    p.add_argument("--muat-ulang", action="store_true", help="Hapus folder Parquet lama lalu tulis ulang")
    p.add_argument("--ulangan", type=int, default=1, help="Jumlah ulangan muat L1 (bawaan 1)")
    p.add_argument("--catat", action="store_true", help="Catat hasil L1 ke results/load.csv")
    p.add_argument("--log", type=Path, help="Salin keluaran ke berkas log (tidak boleh di results/)")
    p.add_argument("--sumber", help="URI HDFS CSV sumber pengganti (untuk uji gagal)")
    p.add_argument("--tujuan", default="parquet", help="Bagian jalur tujuan di bawah skenario (bawaan parquet)")
    p.add_argument("--catatan", default="", help="Catatan opsional untuk results/load.csv")
    p.add_argument("--hanya-periksa", action="store_true", help="Verifikasi folder Parquet yang ada tanpa menulis ulang")
    a = p.parse_args(argv)

    if a.ulangan < 1:
        p.error("--ulangan minimal 1")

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
        tujuan_uri = selesaikan_tujuan(a.skenario, a.tujuan)
        csv_acuan_uri = config.jalur_skenario(a.skenario, "csv/data.csv")
        delta_uri = config.jalur_skenario(a.skenario, "delta")
        sumber_uri = a.sumber if a.sumber else csv_acuan_uri

        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Performance Analyst")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python parquet/muat_skenario.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")
        for name in ("parquet/muat_skenario.py", "delta/muat_skenario.py", "common/baca_csv.py", "common/config.py", "common/spark.py"):
            cetak(f"# SHA256 kode {name} {sha256_berkas(ROOT / name)}")
        cetak(f"# Sumber {sumber_uri}")
        cetak(f"# Tujuan {tujuan_uri}")

        from benchmark import catat
        from common.baca_csv import baca_csv_bersih
        from common.spark import buat_spark, hapus_jalur, jalur_ada

        spark = buat_spark(f"T3c-muat-parquet-{a.skenario}", delta=True)

        catatan_muat = []
        if not a.hanya_periksa:
            if not jalur_ada(spark, sumber_uri):
                cetak(f"[ GAGAL ] Sumber CSV tidak ditemukan di HDFS: {sumber_uri}")
                kode = 1
                return kode

            if jalur_ada(spark, tujuan_uri) and not a.muat_ulang:
                cetak(f"[ GAGAL ] Folder Parquet sudah ada di {tujuan_uri}. Gunakan --muat-ulang untuk menulis ulang.")
                kode = 2
                return kode

            for ulangan in range(1, a.ulangan + 1):
                if jalur_ada(spark, tujuan_uri):
                    hapus_jalur(spark, tujuan_uri)

                mulai = time.perf_counter()
                df = baca_csv_bersih(spark, sumber_uri)
                (
                    df.write.format("parquet")
                    .option("compression", "snappy")
                    .partitionBy(KOLOM_TAHUN)
                    .mode("errorifexists")
                    .save(tujuan_uri)
                )
                detik = time.perf_counter() - mulai

                baris = spark.read.parquet(tujuan_uri).count()
                laju = baris / detik if detik > 0 else 0.0
                waktu_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                cetak(f"# Ulangan {ulangan}/{a.ulangan}: baris={baris} detik={detik:.3f} baris_per_detik={laju:.3f}")
                catatan_muat.append({
                    "waktu_utc": waktu_utc,
                    "skenario": a.skenario,
                    "storage": "parquet",
                    "versi_sumber": "csv",
                    "ulangan": ulangan,
                    "baris": baris,
                    "detik": detik,
                    "baris_per_detik": f"{laju:.3f}",
                    "catatan": a.catatan,
                })
        elif not jalur_ada(spark, tujuan_uri):
            cetak(f"[ GAGAL ] Folder Parquet tidak ditemukan: {tujuan_uri}")
            kode = 1
            return kode

        hasil = verifikasi_parquet(spark, a.skenario, tujuan_uri, csv_acuan_uri, delta_uri)
        lulus_inti = all(ok for _, ok, _ in hasil)

        if a.catat and not a.hanya_periksa:
            if lulus_inti:
                for item in catatan_muat:
                    catat.tambah_baris("load.csv", item)
            ok_k9, ket_k9 = periksa_load_csv(
                config.RESULTS_DIR / "load.csv",
                a.skenario,
                "parquet",
                JUMLAH_RECORD_DIHARAPKAN * FAKTOR_SKENARIO[a.skenario],
                a.ulangan,
            )
            hasil.append(("K9 L1 tercatat di results/load.csv", ok_k9, ket_k9))

        for nama, ok, rincian in hasil:
            cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} {nama}: {rincian}")
        if not a.catat or a.hanya_periksa:
            cetak("# Info K9 dilewati karena --catat tidak diberikan atau mode --hanya-periksa")

        kode = 0 if all(ok for _, ok, _ in hasil) else 1
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        if spark is not None:
            spark.stop()
        cetak(f"KESIMPULAN T3c: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
