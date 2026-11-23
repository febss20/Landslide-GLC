"""Uji gagal tulis pada Delta dan Parquet di jalur sementara s2/g1 (Kartu cadangan G1, Storage Engineer B).

Jalankan dari akar repositori di container spark:
    docker compose exec -T spark python delta/gagal_tulis.py --storage delta --tahap siapkan --log docs/bukti/uas/G1_gagal_tulis.log
    docker compose exec -d spark python delta/gagal_tulis.py --storage delta --tahap tulis
    docker compose exec -T spark pkill -9 -f gagal_tulis.py
    docker compose exec -T spark python delta/gagal_tulis.py --storage delta --tahap periksa --log docs/bukti/uas/G1_gagal_tulis.log
    docker compose exec -T spark python delta/gagal_tulis.py --storage delta --tahap bersihkan --log docs/bukti/uas/G1_gagal_tulis.log

Selalu beroperasi hanya pada <UAS_ROOT>/s2/g1/ dan tidak pernah menyentuh tabel utama.
"""
import argparse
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


def kepala_komit() -> str:
    dari_env = os.getenv("KOMIT_SUMBER", "").strip()
    if dari_env:
        return dari_env
    if shutil.which("git"):
        r = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True)
        if r.returncode == 0 and r.stdout.strip():
            return r.stdout.strip()
    return "tidak tersedia di container"


def jalur_g1_root() -> str:
    return config.jalur_skenario("s2", "g1")


def jalur_g1_tabel(storage: str) -> str:
    if storage not in ("delta", "parquet"):
        raise ValueError(f"Storage tidak sah: {storage}")
    return config.jalur_skenario("s2", f"g1/{storage}")


def daftar_file_part_hdfs(spark, uri: str) -> list[str]:
    """Daftar seluruh jalur berkas part-* di bawah uri (termasuk _temporary jika ada)."""
    from common.spark import _sistem_berkas

    fs, p = _sistem_berkas(spark, uri)
    if not fs.exists(p):
        return []
    hasil = []
    it = fs.listFiles(p, True)
    while it.hasNext():
        st = it.next()
        path_str = st.getPath().toString()
        nama = st.getPath().getName()
        if nama.startswith("part-") and not nama.endswith(".crc"):
            hasil.append(path_str)
    return sorted(hasil)


def periksa_bukti_g1(jalur_md: Path, jalur_log: Path) -> list[tuple[str, bool, str]]:
    """Periksa kriteria terima G1 (K1 sampai K4, C80) termasuk deteksi uji gagal kill sesudah selesai."""
    if not jalur_md.is_file():
        return [("G1-K2 results/gagal_tulis.md ada", False, f"tidak ditemukan: {jalur_md}")]
    if not jalur_log.is_file():
        return [("G1-K1 log G1 ada", False, f"tidak ditemukan: {jalur_log}")]

    teks_md = jalur_md.read_text(encoding="utf-8", errors="replace")
    teks_log = jalur_log.read_text(encoding="utf-8", errors="replace")

    import re

    def cek_kill(tag: str) -> bool:
        m = re.search(
            rf"{tag}\s+waktu_utc=\S+\s+part_baru_sebelum_kill=(\d+)\s+job_selesai_sebelum_kill=(True|False)",
            teks_log,
        )
        return bool(m and int(m.group(1)) > 0 and m.group(2) == "False")

    ok_kill_delta = cek_kill("KILL_DELTA")
    ok_kill_parquet = cek_kill("KILL_PARQUET")
    ok_k1 = ok_kill_delta and ok_kill_parquet

    # K2: tabel jumlah baris sebelum dan sesudah untuk Delta dan Parquet di results/gagal_tulis.md.
    ok_k2 = ("| Storage |" in teks_md and "Delta" in teks_md and "Parquet" in teks_md and ("110330" in teks_md or "110.330" in teks_md))

    # K3: riwayat versi Delta sebelum dan sesudah kill tercatat.
    ok_k3 = ("versi_sebelum" in teks_log or "Versi Delta" in teks_md) and ("versi_sesudah" in teks_log or "Riwayat Delta" in teks_md)

    # K4: /glc/uas.../s2/g1 sudah dihapus.
    ok_k4 = "K4 bersihkan s2/g1: masih_ada=False" in teks_log

    return [
        ("G1-K1 bukti penghentian paksa sebelum job selesai dengan part- baru", ok_k1, f"delta={ok_kill_delta} parquet={ok_kill_parquet}"),
        ("G1-K2 tabel jumlah baris sebelum dan sesudah di results/gagal_tulis.md", ok_k2, f"berkas={jalur_md.name}"),
        ("G1-K3 riwayat versi Delta sebelum dan sesudah kill tercatat", ok_k3, f"ok={ok_k3}"),
        ("G1-K4 folder sementara s2/g1 sudah dihapus", ok_k4, f"ok={ok_k4}"),
    ]


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Uji gagal tulis G1 pada tabel sementara s2/g1.")
    p.add_argument("--storage", choices=["delta", "parquet"], required=True)
    p.add_argument("--tahap", choices=["siapkan", "tulis", "periksa", "bersihkan"], required=True)
    p.add_argument("--penanda-selesai", type=Path, help="Berkas penanda opsional jika tahap tulis selesai penuh")
    p.add_argument("--log", type=Path, help="Salin keluaran ke berkas log (tidak boleh di results/)")
    a = p.parse_args(argv)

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
            validasi_uas_root(config.UAS_ROOT)
        except ValueError as e:
            cetak(f"[ GAGAL ] {e}")
            kode = 2
            return kode

        uri_sumber = config.jalur_skenario("s2", "delta")
        uri_g1 = jalur_g1_root()
        uri_target = jalur_g1_tabel(a.storage)

        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Storage Engineer B")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python delta/gagal_tulis.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        cetak(f"# UAS_ROOT={config.UAS_ROOT} target={uri_target}")

        from common.spark import buat_spark, hapus_jalur, jalur_ada

        spark = buat_spark(f"G1-{a.storage}-{a.tahap}", delta=True)

        if a.tahap == "siapkan":
            if not jalur_ada(spark, uri_sumber):
                cetak(f"[ GAGAL ] Tabel sumber S2 tidak ditemukan: {uri_sumber}")
                kode = 1
                return kode
            if jalur_ada(spark, uri_target):
                hapus_jalur(spark, uri_target)
            df_v0 = spark.read.format("delta").option("versionAsOf", 0).load(uri_sumber)
            writer = df_v0.write.mode("overwrite").partitionBy("tahun")
            if a.storage == "delta":
                writer.format("delta").save(uri_target)
            else:
                writer.parquet(uri_target)
            df_cek = spark.read.format("delta").load(uri_target) if a.storage == "delta" else spark.read.parquet(uri_target)
            jml = df_cek.count()
            parts = daftar_file_part_hdfs(spark, uri_target)
            cetak(f"# SIAPKAN {a.storage}: baris_sebelum={jml} jumlah_part_awal={len(parts)}")
            if a.storage == "delta":
                hist = [(int(r["version"]), str(r["operation"])) for r in spark.sql(f"DESCRIBE HISTORY delta.`{uri_target}`").select("version", "operation").collect()]
                cetak(f"# SIAPKAN delta versi_sebelum={hist}")
            kode = 0 if jml == 110330 else 1

        elif a.tahap == "tulis":
            # Konfigurasi partisi kecil agar penulisan berkas part-* berlangsung bertahap sehingga pkill -9 terjadi saat mid-write.
            spark.conf.set("spark.sql.files.maxRecordsPerFile", "1200")
            df_v0 = spark.read.format("delta").option("versionAsOf", 0).load(uri_sumber).repartition(48, "tahun")
            writer = df_v0.write.mode("append").partitionBy("tahun")
            if a.storage == "delta":
                writer.format("delta").save(uri_target)
            else:
                writer.parquet(uri_target)
            cetak(f"# TULIS_SELESAI {a.storage}")
            if a.penanda_selesai:
                a.penanda_selesai.write_text("SELESAI\n", encoding="utf-8")
            kode = 0

        elif a.tahap == "periksa":
            parts = daftar_file_part_hdfs(spark, uri_target)
            part_temp = [x for x in parts if "_temporary" in x]
            part_utama = [x for x in parts if "_temporary" not in x]
            cetak(f"# PERIKSA {a.storage}: total_part={len(parts)} part_utama={len(part_utama)} part_temporary={len(part_temp)}")
            try:
                df_cek = spark.read.format("delta").load(uri_target) if a.storage == "delta" else spark.read.parquet(uri_target)
                jml = df_cek.count()
                cetak(f"# PERIKSA {a.storage}: baris_sesudah={jml} baca_berhasil=True")
            except Exception as e:
                cetak(f"# PERIKSA {a.storage}: baris_sesudah=ERROR baca_berhasil=False galat={e}")
            if a.storage == "delta":
                hist = [(int(r["version"]), str(r["operation"])) for r in spark.sql(f"DESCRIBE HISTORY delta.`{uri_target}`").select("version", "operation").collect()]
                cetak(f"# PERIKSA delta versi_sesudah={hist}")
            kode = 0

        elif a.tahap == "bersihkan":
            if jalur_ada(spark, uri_g1):
                hapus_jalur(spark, uri_g1)
            masih = jalur_ada(spark, uri_g1)
            cetak(f"[ {'LULUS' if not masih else 'GAGAL'} ] K4 bersihkan s2/g1: masih_ada={masih}")
            kode = 0 if not masih else 1

    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        if spark is not None:
            spark.stop()
        cetak(f"KESIMPULAN G1: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
