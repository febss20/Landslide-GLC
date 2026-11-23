"""Salinan manual tabel Parquet setelah R2 dan sebelum R3 untuk Q6 (Performance Analyst).

Menyalin /glc/uas/s{n}/parquet ke /glc/uas/s{n}/parquet_salinan_v2 memakai FileUtil.copy Hadoop,
lalu mencatat persiapan_detik dan persiapan_byte ke _persiapan.json di folder salinan HDFS
untuk dibaca parquet/time_travel.py pada kartu Q6.

Contoh perintah di container spark:
    docker compose exec -T spark python parquet/salin_versi.py --skenario s1 --catat --log docs/bukti/uas/Q6_salin_s1.log
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shlex
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common import config
from common.kolom import FAKTOR_SKENARIO, JUMLAH_RECORD_DIHARAPKAN, KOLOM_BERSIH
from scripts.data import revisi as t4a

NAMA_METADATA_PERSIAPAN = "_persiapan.json"
NAMA_STATUS_PUTARAN = "_putaran"


def baca_status_putaran_hdfs(spark, jalur_parquet: str) -> int:
    """Baca nomor putaran terakhir dari {jalur_parquet}/_putaran (0 bila belum ada)."""
    from common.spark import _sistem_berkas

    fs, _ = _sistem_berkas(spark, jalur_parquet)
    p = spark._jvm.org.apache.hadoop.fs.Path(f"{jalur_parquet.rstrip('/')}/{NAMA_STATUS_PUTARAN}")
    if not fs.exists(p):
        return 0
    stream = fs.open(p)
    try:
        br = spark._jvm.java.io.BufferedReader(spark._jvm.java.io.InputStreamReader(stream, "UTF-8"))
        teks = (br.readLine() or "").strip().lower()
    finally:
        stream.close()
    if teks.startswith("r"):
        teks = teks[1:]
    if not teks.isdigit():
        raise ValueError(f"Isi _putaran tidak valid pada {jalur_parquet}: {teks!r}")
    return int(teks)


def tulis_teks_hdfs(spark, uri_file: str, isi: str) -> None:
    from common.spark import _sistem_berkas

    fs, p = _sistem_berkas(spark, uri_file)
    out = fs.create(p, True)
    try:
        out.write(bytearray(isi.encode("utf-8")))
    finally:
        out.close()


def baca_metadata_persiapan(spark, jalur_salinan: str) -> dict:
    """Baca persiapan_detik dan persiapan_byte dari {jalur_salinan}/_persiapan.json."""
    from common.spark import _sistem_berkas

    uri = f"{jalur_salinan.rstrip('/')}/{NAMA_METADATA_PERSIAPAN}"
    fs, p = _sistem_berkas(spark, uri)
    if not fs.exists(p):
        raise FileNotFoundError(f"Metadata persiapan Q6 tidak ditemukan: {uri}")
    stream = fs.open(p)
    try:
        br = spark._jvm.java.io.BufferedReader(spark._jvm.java.io.InputStreamReader(stream, "UTF-8"))
        baris = []
        while True:
            l = br.readLine()
            if l is None:
                break
            baris.append(l)
    finally:
        stream.close()
    return json.loads("\n".join(baris))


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


def buat_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Salin manual Parquet v2 (sesudah R2, sebelum R3) untuk Q6.")
    p.add_argument("--skenario", required=True, choices=("s1", "s2", "s3", "s4"))
    p.add_argument("--tujuan", default="parquet_salinan_v2", help="Nama folder tujuan relatif di skenario HDFS")
    p.add_argument("--muat-ulang", action="store_true", help="Timpa salinan tujuan bila sudah ada")
    p.add_argument("--abaikan-putaran", action="store_true", help="Lewati syarat _putaran == 2 (khusus uji gagal Q6)")
    p.add_argument("--catat", action="store_true", help="Simpan persiapan_detik dan persiapan_byte ke _persiapan.json")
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
        log_file = a.log.open("w", encoding="utf-8", newline="\n")

    def cetak(baris: str) -> None:
        print(baris)
        if log_file:
            log_file.write(baris + "\n")

    kode = 1
    spark = None
    try:
        uri_src = config.jalur_skenario(a.skenario, "parquet")
        uri_dst = config.jalur_skenario(a.skenario, a.tujuan)
        uri_delta = config.jalur_skenario(a.skenario, "delta")

        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Performance Analyst")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python parquet/salin_versi.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")
        for name in ("parquet/salin_versi.py", "common/config.py", "common/kolom.py", "common/spark.py"):
            cetak(f"# SHA256 kode {name} {sha256_berkas(ROOT / name)}")
        cetak(f"# Sumber {uri_src} -> Tujuan {uri_dst}")

        from common.spark import _sistem_berkas, buat_spark, jalur_ada

        spark = buat_spark(f"Q6-salin-parquet-{a.skenario}", delta=True)
        if not jalur_ada(spark, uri_src):
            cetak(f"[ GAGAL ] Tabel Parquet sumber tidak ditemukan: {uri_src}")
            kode = 2
            return kode

        putaran_kini = baca_status_putaran_hdfs(spark, uri_src)
        cetak(f"# Status _putaran Parquet sumber: r{putaran_kini}")
        if not a.abaikan_putaran and putaran_kini != 2:
            cetak(
                f"[ GAGAL ] Salinan v2 harus dibuat setelah R2 dan sebelum R3 "
                f"(status saat ini r{putaran_kini}, harus r2)"
            )
            kode = 2
            return kode

        fs, p_src = _sistem_berkas(spark, uri_src)
        _, p_dst = _sistem_berkas(spark, uri_dst)
        if fs.exists(p_dst):
            if not a.muat_ulang:
                cetak(f"[ GAGAL ] Tujuan salinan sudah ada: {uri_dst} (gunakan --muat-ulang untuk menimpa)")
                kode = 2
                return kode
            fs.delete(p_dst, True)

        conf = spark._jsc.hadoopConfiguration()
        FileUtil = spark._jvm.org.apache.hadoop.fs.FileUtil

        mulai = time.perf_counter()
        ok_copy = bool(FileUtil.copy(fs, p_src, fs, p_dst, False, True, conf))
        persiapan_detik = time.perf_counter() - mulai
        if not ok_copy:
            raise RuntimeError(f"FileUtil.copy mengembalikan False untuk {uri_src} -> {uri_dst}")

        # Hitung byte salinan sebelum menulis _persiapan.json agar murni byte data Parquet v2.
        persiapan_byte = int(fs.getContentSummary(p_dst).getLength())
        sumber_byte = int(fs.getContentSummary(p_src).getLength())
        jumlah_file = int(fs.getContentSummary(p_dst).getFileCount())
        cetak(
            f"# Salinan selesai: persiapan_detik={persiapan_detik:.3f} "
            f"persiapan_byte={persiapan_byte} sumber_byte={sumber_byte} jumlah_file={jumlah_file}"
        )

        if a.catat:
            meta = {
                "waktu_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "skenario": a.skenario,
                "putaran_sumber": f"r{putaran_kini}",
                "persiapan_detik": round(persiapan_detik, 6),
                "persiapan_byte": persiapan_byte,
                "sumber_byte": sumber_byte,
                "jumlah_file": jumlah_file,
            }
            tulis_teks_hdfs(
                spark,
                f"{uri_dst.rstrip('/')}/{NAMA_METADATA_PERSIAPAN}",
                json.dumps(meta, indent=2, sort_keys=True) + "\n",
            )
            cetak(f"# Metadata ditulis ke {uri_dst.rstrip('/')}/{NAMA_METADATA_PERSIAPAN}")

        # Verifikasi salinan terbaca utuh dan identik dengan Delta versionAsOf 2.
        df_salin = spark.read.parquet(uri_dst).select(*KOLOM_BERSIH)
        n_salin = int(df_salin.count())
        target_n = JUMLAH_RECORD_DIHARAPKAN * FAKTOR_SKENARIO[a.skenario]
        hasil_cek = [
            ("jumlah baris salinan v2", n_salin == target_n, f"baris={n_salin} target={target_n}"),
            (
                "persiapan_byte sama dengan byte sumber r2",
                persiapan_byte == sumber_byte and persiapan_byte > 0,
                f"persiapan_byte={persiapan_byte} sumber_byte={sumber_byte}",
            ),
        ]

        if not a.abaikan_putaran and jalur_ada(spark, uri_delta):
            df_d2 = spark.read.format("delta").option("versionAsOf", 2).load(uri_delta).select(*KOLOM_BERSIH)
            sel_ab = int(df_salin.exceptAll(df_d2).count())
            sel_ba = int(df_d2.exceptAll(df_salin).count())
            hasil_cek.append((
                "salinan Parquet v2 identik dengan Delta versionAsOf 2",
                sel_ab == 0 and sel_ba == 0,
                f"parquet_minus_delta={sel_ab} delta_minus_parquet={sel_ba}",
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
        cetak(f"KESIMPULAN salin_versi: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
