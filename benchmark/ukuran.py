"""Pengukur ukuran disk HDFS (Delta dan Parquet) serta memori Redis untuk kartu U1 (Performance Analyst).

Jalankan dari akar repositori di container spark:
    docker compose exec -T spark python benchmark/ukuran.py --skenario s1 --storage delta --tahap v0 --catat --log docs/bukti/uas/U1_v0.log
    docker compose exec -T spark python benchmark/ukuran.py --periksa results/ukuran.csv --tahap-wajib v0 --log docs/bukti/uas/U1_v0_periksa.log

Delta dan Parquet diukur dengan FileSystem.getContentSummary Hadoop (getLength tanpa replikasi).
Redis diukur dengan INFO memory (used_memory) dan DBSIZE pada REDIS_DB_UAS.
"""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import shutil
import subprocess
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmark import catat
from common import config
from common.kolom import FAKTOR_SKENARIO

URUTAN_TAHAP_HDFS = ("v0", "r1", "r2", "r3", "r4", "r5")
TAHAP_SAH = ("v0", "r1", "r2", "r3", "r4", "r5", "v5")
STORAGE_SAH = ("delta", "parquet", "redis")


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


def validasi_db_uas(db: int) -> None:
    if int(db) <= 0:
        raise ValueError(f"REDIS_DB_UAS harus lebih dari 0, terbaca {db}")


def parse_fsck(teks: str) -> dict:
    def angka(pola: str):
        m = re.search(pola, teks)
        return int(m.group(1)) if m else None

    m_rep = re.search(r"Average block replication:\s+([0-9.]+)", teks)
    return {
        "healthy": "Status: HEALTHY" in teks,
        "total_files": angka(r"Total files:\s+(\d+)"),
        "under_replicated": angka(r"Under-replicated blocks:\s+(\d+)"),
        "missing_blocks": angka(r"Missing blocks:\s+(\d+)"),
        "corrupt_blocks": angka(r"Corrupt blocks:\s+(\d+)"),
        "avg_replication": float(m_rep.group(1)) if m_rep else None,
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
        and info["avg_replication"] == 1.0
    )
    rincian = (
        f"healthy={info['healthy']} files={info['total_files']} "
        f"under_replicated={info['under_replicated']} avg_rep={info['avg_replication']}"
    )
    return ok, rincian


def hitung_rasio(byte_total: int, byte_csv_sumber: int) -> str:
    if byte_csv_sumber <= 0:
        raise ValueError(f"byte_csv_sumber harus positif, terbaca {byte_csv_sumber}")
    return f"{byte_total / byte_csv_sumber:.6f}"


def ukur_hdfs(spark, skenario: str, storage: str, tahap: str, jalur_tabel: str = None, jalur_csv: str = None) -> dict:
    """Ukur ukuran tabel Delta atau Parquet di HDFS memakai FileSystem.getContentSummary."""
    from common.spark import _sistem_berkas

    uri_tabel = jalur_tabel or config.jalur_skenario(skenario, storage)
    uri_csv = jalur_csv or config.jalur_skenario(skenario, "csv/data.csv")

    fs, p_tabel = _sistem_berkas(spark, uri_tabel)
    if not fs.exists(p_tabel):
        raise FileNotFoundError(f"Jalur tabel tidak ditemukan di HDFS: {uri_tabel}")
    _, p_csv = _sistem_berkas(spark, uri_csv)
    if not fs.exists(p_csv):
        raise FileNotFoundError(f"CSV sumber tidak ditemukan di HDFS: {uri_csv}")

    ringkas_total = fs.getContentSummary(p_tabel)
    byte_total = int(ringkas_total.getLength())
    jumlah_file = int(ringkas_total.getFileCount())
    byte_csv = int(fs.getFileStatus(p_csv).getLen())

    if storage == "delta":
        p_log = spark._jvm.org.apache.hadoop.fs.Path(f"{uri_tabel.rstrip('/')}/_delta_log")
        byte_log = int(fs.getContentSummary(p_log).getLength()) if fs.exists(p_log) else 0
        byte_data = byte_total - byte_log
    else:
        byte_log = 0
        byte_data = byte_total

    return {
        "waktu_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "skenario": skenario,
        "storage": storage,
        "tahap": tahap,
        "byte_data": byte_data,
        "byte_log": byte_log,
        "byte_total": byte_total,
        "jumlah_file": jumlah_file,
        "jumlah_kunci": "",
        "byte_csv_sumber": byte_csv,
        "rasio_csv": hitung_rasio(byte_total, byte_csv),
    }


def ukuran_csv_webhdfs(uri_csv: str, timeout: float = 15.0) -> int:
    parsed = urllib.parse.urlparse(uri_csv)
    host = parsed.hostname or urllib.parse.urlparse(config.HDFS_URI).hostname or "namenode"
    port = os.getenv("HDFS_WEB_PORT", "9870")
    url = f"http://{host}:{port}/webhdfs/v1{urllib.parse.quote(parsed.path)}?op=GETFILESTATUS"
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    return int(data["FileStatus"]["length"])


def ukur_redis(skenario: str, tahap: str, jalur_csv: str = None) -> dict:
    """Ukur memori dan jumlah kunci Redis pada REDIS_DB_UAS."""
    import redis

    validasi_db_uas(config.REDIS_DB_UAS)
    uri_csv = jalur_csv or config.jalur_skenario(skenario, "csv/data.csv")
    byte_csv = ukuran_csv_webhdfs(uri_csv)

    r = redis.Redis(host=config.REDIS_HOST, port=config.REDIS_PORT, db=config.REDIS_DB_UAS, decode_responses=True)
    used_mem = int(r.info("memory")["used_memory"])
    dbsize = int(r.dbsize())

    return {
        "waktu_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "skenario": skenario,
        "storage": "redis",
        "tahap": tahap,
        "byte_data": "",
        "byte_log": "",
        "byte_total": used_mem,
        "jumlah_file": "",
        "jumlah_kunci": dbsize,
        "byte_csv_sumber": byte_csv,
        "rasio_csv": hitung_rasio(used_mem, byte_csv),
    }


def periksa_ukuran_csv(jalur: Path, tahap_wajib: str = "v0") -> list[tuple[str, bool, str]]:
    """Periksa berkas ukuran.csv menurut kriteria terima U1 (K1, K2, dan K3)."""
    p = Path(jalur)
    if not p.is_file():
        return [("K1 kelengkapan", False, f"berkas tidak ada: {p}")]

    with p.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        rows = list(reader)

    kolom_wajib = catat.KOLOM_RESULTS["ukuran.csv"]
    if header != kolom_wajib or not rows:
        return [("K1 kelengkapan", False, f"header_cocok={header == kolom_wajib} baris={len(rows)}")]

    ada = {(r["skenario"], r["storage"], r["tahap"]) for r in rows}
    wajib = set()
    if tahap_wajib == "v0":
        for s in FAKTOR_SKENARIO:
            wajib.add((s, "delta", "v0"))
            wajib.add((s, "parquet", "v0"))
        wajib.add(("s4", "redis", "v0"))
    else:
        for s in FAKTOR_SKENARIO:
            for t in URUTAN_TAHAP_HDFS:
                wajib.add((s, "delta", t))
                wajib.add((s, "parquet", t))
            wajib.add((s, "redis", "v5"))
        wajib.add(("s4", "redis", "v0"))

    hilang = sorted(wajib - ada)
    hasil = [(
        "K1 kelengkapan",
        len(hilang) == 0,
        f"baris={len(rows)} wajib={len(wajib)} hilang={len(hilang)} contoh={hilang[:5]}",
    )]

    # K2: byte_total Delta tidak boleh turun dari tahap lebih awal ke tahap lebih akhir.
    delta_per_skenario: dict[str, dict[str, int]] = {}
    for r in rows:
        if r["storage"] == "delta" and r["tahap"] in URUTAN_TAHAP_HDFS:
            delta_per_skenario.setdefault(r["skenario"], {})[r["tahap"]] = int(r["byte_total"])

    turun = []
    for skenario, peta in sorted(delta_per_skenario.items()):
        tahap_ada = [t for t in URUTAN_TAHAP_HDFS if t in peta]
        for t1, t2 in zip(tahap_ada, tahap_ada[1:]):
            if peta[t2] < peta[t1]:
                turun.append(f"{skenario}:{t1}({peta[t1]})>{t2}({peta[t2]})")
    hasil.append((
        "K2 Delta tidak mengecil",
        len(turun) == 0,
        "monoton naik atau tetap" if not turun else f"turun={turun}",
    ))

    # K3: rasio_csv sama dengan byte_total / byte_csv_sumber dan komponen konsisten.
    salah_rasio = []
    for idx, r in enumerate(rows, 2):
        bt = int(r["byte_total"])
        bcsv = int(r["byte_csv_sumber"])
        rasio_baca = float(r["rasio_csv"])
        rasio_hitung = bt / bcsv if bcsv > 0 else -1.0
        if bt <= 0 or bcsv <= 0 or abs(rasio_baca - rasio_hitung) > 1e-5:
            salah_rasio.append(f"baris {idx} ({r['skenario']},{r['storage']},{r['tahap']})")
        if r["storage"] in ("delta", "parquet"):
            bd = int(r["byte_data"])
            bl = int(r["byte_log"])
            if bd + bl != bt or int(r["jumlah_file"]) <= 0:
                salah_rasio.append(f"jumlah komponen baris {idx}")
        elif r["storage"] == "redis":
            if int(r["jumlah_kunci"]) <= 0:
                salah_rasio.append(f"jumlah_kunci baris {idx}")
    hasil.append((
        "K3 rasio dan komponen ukuran",
        len(salah_rasio) == 0,
        f"diperiksa={len(rows)} salah={len(salah_rasio)} contoh={salah_rasio[:5]}",
    ))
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
    p = argparse.ArgumentParser(description="Ukur ukuran disk HDFS dan memori Redis untuk kartu U1.")
    p.add_argument("--skenario", choices=list(FAKTOR_SKENARIO))
    p.add_argument("--storage", choices=list(STORAGE_SAH))
    p.add_argument("--tahap", choices=list(TAHAP_SAH))
    p.add_argument("--catat", action="store_true", help="Tulis hasil pengukuran ke results/ukuran.csv")
    p.add_argument("--tujuan", help="Bagian jalur relatif tabel di bawah skenario (untuk uji sementara)")
    p.add_argument("--periksa", type=Path, help="Periksa satu berkas ukuran.csv terhadap kriteria U1")
    p.add_argument("--tahap-wajib", choices=["v0", "semua"], default="v0", help="Cakupan kelengkapan untuk --periksa")
    p.add_argument("--log", type=Path, help="Salin keluaran ke berkas log (tidak boleh di results/)")
    a = p.parse_args(argv)

    if not a.periksa and not (a.skenario and a.storage and a.tahap):
        p.error("Wajib memberikan --skenario, --storage, dan --tahap, atau gunakan --periksa")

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
        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Performance Analyst")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python benchmark/ukuran.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")
        for name in ("benchmark/ukuran.py", "common/config.py", "benchmark/catat.py"):
            cetak(f"# SHA256 kode {name} {sha256_berkas(ROOT / name)}")

        if a.periksa:
            hasil = periksa_ukuran_csv(a.periksa, tahap_wajib=a.tahap_wajib)
            for nama, ok, rincian in hasil:
                cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {rincian}")
            kode = 0 if all(ok for _, ok, _ in hasil) else 1
            return kode

        try:
            validasi_uas_root(config.UAS_ROOT)
            if a.storage == "redis":
                validasi_db_uas(config.REDIS_DB_UAS)
        except ValueError as e:
            cetak(f"[ GAGAL ] {e}")
            kode = 2
            return kode

        if a.storage in ("delta", "parquet"):
            from common.spark import buat_spark
            jalur_tabel = config.jalur_skenario(a.skenario, a.tujuan) if a.tujuan else config.jalur_skenario(a.skenario, a.storage)
            cetak(f"# Target {jalur_tabel}")
            spark = buat_spark(f"U1-ukuran-{a.storage}-{a.skenario}-{a.tahap}", delta=False)
            baris = ukur_hdfs(spark, a.skenario, a.storage, a.tahap, jalur_tabel=jalur_tabel)
            ok_rep, ket_rep = periksa_replikasi_hdfs(jalur_tabel)
            hasil = [
                (
                    "K3 rasio dan komponen ukuran",
                    baris["byte_total"] > 0 and baris["byte_data"] + baris["byte_log"] == baris["byte_total"],
                    (
                        f"byte_data={baris['byte_data']} byte_log={baris['byte_log']} "
                        f"byte_total={baris['byte_total']} jumlah_file={baris['jumlah_file']} "
                        f"byte_csv={baris['byte_csv_sumber']} rasio_csv={baris['rasio_csv']}"
                    ),
                ),
                ("K4 replikasi HDFS 1", ok_rep, ket_rep),
            ]
        else:
            cetak(f"# Target Redis {config.REDIS_HOST}:{config.REDIS_PORT} db={config.REDIS_DB_UAS}")
            baris = ukur_redis(a.skenario, a.tahap)
            hasil = [
                (
                    "K3 memori dan rasio Redis",
                    baris["byte_total"] > 0 and baris["jumlah_kunci"] > 0,
                    (
                        f"used_memory={baris['byte_total']} jumlah_kunci={baris['jumlah_kunci']} "
                        f"byte_csv={baris['byte_csv_sumber']} rasio_csv={baris['rasio_csv']}"
                    ),
                ),
            ]

        lulus_ukur = all(ok for _, ok, _ in hasil)
        if a.catat and lulus_ukur:
            catat.tambah_baris("ukuran.csv", baris)
            cetak(f"# Tercatat di results/ukuran.csv: {a.skenario} {a.storage} {a.tahap}")

        for nama, ok, rincian in hasil:
            cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} {a.storage} {a.tahap} {nama}: {rincian}")
        kode = 0 if lulus_ukur else 1
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        if spark is not None:
            spark.stop()
        cetak(f"KESIMPULAN U1: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
