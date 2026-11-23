"""Benchmark konkurensi K1 (banyak klien untuk Redis, Delta, dan Parquet pada S4 v5, Performance Analyst).

Jalankan dari akar repositori di container spark:
    docker compose exec -T spark python benchmark/konkurensi.py --skenario s4 --storage redis --klien 1 10 50 --durasi 60 --catat --log docs/bukti/uas/K1_redis.log
    docker compose exec -T spark python benchmark/konkurensi.py --skenario s4 --storage delta --klien 1 10 50 --durasi 60 --catat --log docs/bukti/uas/K1_delta.log
    docker compose exec -T spark python benchmark/konkurensi.py --skenario s4 --storage parquet --klien 1 10 50 --durasi 60 --catat --log docs/bukti/uas/K1_parquet.log
    python benchmark/konkurensi.py --periksa results/konkurensi.csv --log docs/bukti/uas/K1_periksa.log
"""
import argparse
from collections import defaultdict
import csv
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path, PurePosixPath
import random
import shlex
import shutil
import subprocess
import sys
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmark import catat, q1_q3, ringkas
from common import config
from common.kolom import FAKTOR_SKENARIO

STORAGE_K1 = ("redis", "delta", "parquet")
DAFTAR_QUERY = q1_q3.DAFTAR_QUERY
KLIEN_WAJIB = (1, 10, 50)


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


def validasi_parameter(durasi: float, klien_list: list[int]) -> None:
    if durasi <= 0:
        raise ValueError(f"--durasi harus lebih dari 0 (pembagian nol ditolak), terbaca {durasi}")
    if not klien_list or any(int(k) <= 0 for k in klien_list):
        raise ValueError(f"--klien harus bilangan bulat positif, terbaca {klien_list}")


def validasi_db_uas(db: int) -> None:
    if int(db) <= 0:
        raise ValueError(f"REDIS_DB_UAS harus lebih dari 0, terbaca {db}")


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


def periksa_konkurensi_csv(jalur: Path) -> list[tuple[str, bool, str]]:
    """Periksa kelengkapan 36 baris dan konsistensi QPS results/konkurensi.csv (K1, K2, C82)."""
    p = Path(jalur)
    if not p.is_file():
        return [("C82 berkas konkurensi.csv ada", False, f"tidak ditemukan: {p}")]
    with p.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        rows = list(reader)
    if header != catat.KOLOM_RESULTS["konkurensi.csv"] or not rows:
        return [("C82 header konkurensi.csv", False, f"header_cocok={header == catat.KOLOM_RESULTS['konkurensi.csv']} baris={len(rows)}")]

    ada = set()
    salah_qps = []
    salah_nilai = []
    for idx, r in enumerate(rows, 2):
        ada.add((r["storage"], r["query"], int(r["klien"])))
        dur = float(r["durasi_detik"])
        jml = int(r["jumlah_query"])
        qps = float(r["qps"])
        p50 = float(r["p50_ms"])
        p95 = float(r["p95_ms"])
        if dur <= 0 or jml <= 0 or p50 <= 0 or p95 < p50:
            salah_nilai.append(idx)
            continue
        qps_h = jml / dur
        if abs(qps - qps_h) > max(0.01, 0.005 * qps_h):
            salah_qps.append((idx, qps, qps_h))

    wajib = {(st, q, k) for st in STORAGE_K1 for q in DAFTAR_QUERY for k in KLIEN_WAJIB}
    kurang = sorted(wajib - ada)
    return [
        ("K1 kelengkapan 36 baris (3 storage x 4 query x 3 klien)", len(rows) == 36 and not kurang, f"baris={len(rows)} kurang={kurang[:5]}"),
        ("K2 konsistensi qps=jumlah_query/durasi_detik dan metrik positif", not salah_qps and not salah_nilai, f"salah_qps={salah_qps[:5]} salah_nilai={salah_nilai[:5]}"),
    ]


def jalankan_tingkat_klien(
    storage: str,
    n_klien: int,
    durasi: float,
    anchor_id: int,
    acuan: dict[str, object],
    pool=None,
    spark=None,
    jalur_tabel: str | None = None,
) -> dict:
    """Jalankan n_klien thread secara serentak selama durasi detik untuk Q1, Q2g, Q2n, Q3 bergiliran."""
    kunci_lock = threading.Lock()
    latensi: dict[str, list[float]] = {q: [] for q in DAFTAR_QUERY}
    diperiksa = 0
    salah = 0
    galat_list: list[str] = []
    penghalang = threading.Barrier(n_klien)

    mulai_bersama = [0.0]

    def pekerja(tid: int) -> None:
        nonlocal diperiksa, salah
        rng = random.Random(1000 + n_klien * 100 + tid)
        lokal_lat: dict[str, list[float]] = {q: [] for q in DAFTAR_QUERY}
        lokal_cek = 0
        lokal_salah = 0
        lokal_galat = []
        r_lokal = None
        if storage == "redis":
            import redis
            r_lokal = redis.Redis(connection_pool=pool)

        if penghalang.wait() == 0:
            mulai_bersama[0] = time.perf_counter()
        penghalang.wait()

        batas = mulai_bersama[0] + durasi
        putaran = 0
        while time.perf_counter() < batas:
            for q in DAFTAR_QUERY:
                if time.perf_counter() >= batas and putaran > 0:
                    break
                try:
                    if storage == "redis":
                        hasil, _, ms = q1_q3.jalankan_query_redis(r_lokal, q, anchor_id)
                    else:
                        hasil, _, ms = q1_q3.jalankan_query_spark(spark, storage, jalur_tabel, q, anchor_id)
                    lokal_lat[q].append(ms)
                    # Periksa jawaban pada putaran pertama tiap thread + sampel acak 1%.
                    if putaran == 0 or rng.random() < 0.01:
                        lokal_cek += 1
                        if hasil != acuan[q]:
                            lokal_salah += 1
                except Exception as e:
                    lokal_galat.append(f"tid={tid} {q}: {e}")
            putaran += 1

        with kunci_lock:
            for q in DAFTAR_QUERY:
                latensi[q].extend(lokal_lat[q])
            diperiksa += lokal_cek
            salah += lokal_salah
            galat_list.extend(lokal_galat)

    threads = [threading.Thread(target=pekerja, args=(i,), daemon=True) for i in range(n_klien)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    durasi_aktual = max(time.perf_counter() - mulai_bersama[0], 0.001)

    return {
        "durasi_detik": durasi_aktual,
        "latensi": latensi,
        "diperiksa": diperiksa,
        "salah": salah,
        "galat": galat_list,
    }


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Benchmark konkurensi K1 pada S4 v5.")
    p.add_argument("--skenario", choices=list(FAKTOR_SKENARIO), default="s4")
    p.add_argument("--storage", choices=list(STORAGE_K1))
    p.add_argument("--klien", type=int, nargs="+", default=[1, 10, 50])
    p.add_argument("--durasi", type=float, default=60.0)
    p.add_argument("--catat", action="store_true", help="Tulis hasil ke results/konkurensi.csv")
    p.add_argument("--periksa", type=Path, help="Periksa berkas results/konkurensi.csv (C82)")
    p.add_argument("--log", type=Path, help="Salin keluaran ke berkas log (tidak boleh di results/)")
    a = p.parse_args(argv)

    if not a.periksa and not a.storage:
        p.error("Wajib memberikan --storage atau --periksa")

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
    pool = None
    try:
        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Performance Analyst")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python benchmark/konkurensi.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")

        if a.periksa:
            hasil = periksa_konkurensi_csv(a.periksa)
            for nama, ok, rincian in hasil:
                cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {rincian}")
            kode = 0 if all(ok for _, ok, _ in hasil) else 1
            return kode

        try:
            validasi_parameter(a.durasi, a.klien)
            validasi_db_uas(config.REDIS_DB_UAS)
            validasi_uas_root(config.UAS_ROOT)
        except ValueError as e:
            cetak(f"[ GAGAL ] {e}")
            kode = 1
            return kode

        anchor_id = q1_q3.anchor_event_id(a.skenario)
        jalur_tabel = None
        acuan = {}

        if a.storage == "redis":
            import redis

            maks_conn = max(max(a.klien) + 8, 64)
            pool = redis.ConnectionPool(
                host=config.REDIS_HOST,
                port=config.REDIS_PORT,
                db=config.REDIS_DB_UAS,
                max_connections=maks_conn,
                decode_responses=True,
            )
            r_ref = redis.Redis(connection_pool=pool)
            acuan = q1_q3.kumpulkan_jawaban_redis(r_ref, anchor_id)
        else:
            from pyspark.sql import SparkSession
            from common.spark import PAKET_DELTA, jalur_ada

            jalur_tabel = config.jalur_skenario(a.skenario, a.storage)
            spark = (
                SparkSession.builder.appName(f"K1-{a.storage}-{a.skenario}")
                .master("local[*]")
                .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
                .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "8"))
                .config("spark.ui.showConsoleProgress", "false")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.hadoop.dfs.replication", "1")
                .config("spark.scheduler.mode", "FAIR")
                .config("spark.jars.packages", PAKET_DELTA)
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                .getOrCreate()
            )
            spark.sparkContext.setLogLevel("WARN")
            if not jalur_ada(spark, jalur_tabel):
                cetak(f"[ GAGAL ] Tabel tidak ditemukan di HDFS: {jalur_tabel}")
                kode = 1
                return kode
            cetak(f"# Spark scheduler.mode={spark.sparkContext.getConf().get('spark.scheduler.mode')}")
            acuan = q1_q3.kumpulkan_jawaban_spark(spark, a.storage, jalur_tabel, anchor_id)

        if not all(bool(acuan.get(q)) for q in DAFTAR_QUERY):
            cetak(f"[ GAGAL ] Jawaban acuan tunggal kosong untuk {a.skenario} {a.storage}")
            kode = 1
            return kode
        cetak(f"# Acuan tunggal {a.skenario} {a.storage} siap: Q1 korban={acuan['Q1'].get('korban')}, Q2g={len(acuan['Q2g'])}, Q2n={len(acuan['Q2n'])}, Q3 terbaru={len(acuan['Q3']['terbaru'])}")

        catatan_baris = []
        semua_ok = True
        for n_klien in a.klien:
            cetak(f"# Mulai {a.storage} klien={n_klien} durasi={a.durasi}s")
            res = jalankan_tingkat_klien(
                storage=a.storage,
                n_klien=n_klien,
                durasi=a.durasi,
                anchor_id=anchor_id,
                acuan=acuan,
                pool=pool,
                spark=spark,
                jalur_tabel=jalur_tabel,
            )
            ok_tingkat = res["salah"] == 0 and len(res["galat"]) == 0 and res["diperiksa"] > 0
            for q in DAFTAR_QUERY:
                if not res["latensi"][q]:
                    ok_tingkat = False
            if not ok_tingkat:
                semua_ok = False
            cetak(
                f"[ {'LULUS' if ok_tingkat else 'GAGAL'} ] K3 {a.storage} klien={n_klien}: "
                f"durasi={res['durasi_detik']:.3f}s diperiksa={res['diperiksa']} salah={res['salah']} galat={len(res['galat'])}"
            )
            if res["galat"]:
                cetak(f"# Contoh galat: {res['galat'][:3]}")

            waktu_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            for q in DAFTAR_QUERY:
                lats = res["latensi"][q]
                jml = len(lats)
                qps = jml / res["durasi_detik"]
                p50 = ringkas.persentil_peringkat(lats, 50) if lats else 0.0
                p95 = ringkas.persentil_peringkat(lats, 95) if lats else 0.0
                cetak(
                    f"# {a.storage} klien={n_klien} {q}: jumlah={jml} durasi={res['durasi_detik']:.3f}s "
                    f"qps={qps:.3f} p50={p50:.3f}ms p95={p95:.3f}ms"
                )
                catatan_baris.append({
                    "waktu_utc": waktu_utc,
                    "skenario": a.skenario,
                    "storage": a.storage,
                    "query": q,
                    "klien": n_klien,
                    "durasi_detik": res["durasi_detik"],
                    "jumlah_query": jml,
                    "qps": f"{qps:.3f}",
                    "p50_ms": p50,
                    "p95_ms": p95,
                })

        if a.catat and semua_ok:
            for item in catatan_baris:
                catat.tambah_baris("konkurensi.csv", item)
            cetak(f"# Tercatat {len(catatan_baris)} baris di results/konkurensi.csv")

        kode = 0 if semua_ok else 1
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        if spark is not None:
            spark.stop()
        if pool is not None:
            pool.disconnect()
        cetak(f"KESIMPULAN K1: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
