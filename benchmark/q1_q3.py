"""Benchmark Q1 sampai Q3 (lookup, top-N, dan ringkasan negara) pada v5 (Performance Analyst & Storage Engineer A).

Jalankan dari akar repositori di container spark:
    docker compose exec -T spark python benchmark/q1_q3.py --skenario s4 --storage redis --cache hangat --catat --log docs/bukti/uas/Q13_s4.log
    docker compose exec -T spark python benchmark/q1_q3.py --skenario s4 --storage delta --cache hangat --catat --log docs/bukti/uas/Q13_s4.log
    docker compose exec -T spark python benchmark/q1_q3.py --skenario s4 --storage parquet --cache hangat --catat --log docs/bukti/uas/Q13_s4.log
    docker compose exec -T spark python benchmark/q1_q3.py --skenario s4 --storage delta --cache dingin --ulangan-ke 1 --catat --log docs/bukti/uas/Q13_s4.log
    python benchmark/q1_q3.py --periksa results/q1_q3.csv --log docs/bukti/uas/Q13_periksa.log

Semua query dijalankan pada v5 (Delta versi terbaru, Parquet sesudah R5, Redis glc:v5).
"""
import argparse
from collections import defaultdict
import csv
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path, PurePosixPath
import shlex
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmark import catat
from common import config
from common.kolom import FAKTOR_SKENARIO

STORAGE_Q13 = ("redis", "delta", "parquet")
STORAGE_SPARK = ("delta", "parquet")
CACHE_Q13 = ("hangat", "dingin")
DAFTAR_QUERY = ("Q1", "Q2g", "Q2n", "Q3")

ANCHOR_BASE_ID = 4924
KORBAN_Q1_S1_V5_ACUAN = 5001  # R4 deterministik pada S1 v5 menaikkan korban 4924 dari 5000 menjadi 5001 (sama dengan A4 v5).
KORBAN_Q1_S2_S4_V5_ACUAN = 5000


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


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


def anchor_event_id(skenario: str) -> int:
    faktor = FAKTOR_SKENARIO[skenario]
    return ANCHOR_BASE_ID + (faktor - 1) * 1_000_000


def parameter_query(skenario: str) -> dict[str, str]:
    return {
        "Q1": str(anchor_event_id(skenario)),
        "Q2g": "global",
        "Q2n": "ID",
        "Q3": "ID",
    }


def korban_q1_acuan(skenario: str) -> int:
    return KORBAN_Q1_S1_V5_ACUAN if skenario == "s1" else KORBAN_Q1_S2_S4_V5_ACUAN


def normalisasi_ev_row(baris: dict) -> dict[str, str]:
    """Konversi satu baris Q1 menjadi peta field ringkas identik dengan HASH Redis."""
    hasil = {}
    for k, v in baris.items():
        if v is not None and v != "":
            hasil[k] = str(v)
    return hasil


def normalisasi_q3_redis(ringkas: dict[str, str], terbaru: list[str]) -> dict:
    pemicu = {}
    for k, v in ringkas.items():
        if k.startswith("pemicu:"):
            pemicu[k[len("pemicu:"):]] = int(v)
    return {
        "jumlah": int(ringkas["jumlah"]) if "jumlah" in ringkas else 0,
        "korban": int(ringkas["korban"]) if "korban" in ringkas else 0,
        "pemicu": pemicu,
        "terbaru": [str(x) for x in terbaru],
    }


def normalisasi_q3_spark(rows_pemicu, rows_terbaru) -> dict:
    pemicu = {}
    total_jumlah = 0
    total_korban = 0
    for r in rows_pemicu:
        jml = int(r["jumlah"])
        krb = int(r["korban"] or 0)
        pemicu[str(r["pemicu"])] = jml
        total_jumlah += jml
        total_korban += krb
    return {
        "jumlah": total_jumlah,
        "korban": total_korban,
        "pemicu": pemicu,
        "terbaru": [str(r["event_id"]) for r in rows_terbaru],
    }


def muat_acuan_a4_v5(jalur_a4: Path, lingkup: str) -> list[tuple[str, int]]:
    hasil = []
    with Path(jalur_a4).open(encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            if r["versi"] == "v5" and r["lingkup"] == lingkup:
                hasil.append((int(r["peringkat"]), str(r["event_id"]), int(r["korban"])))
    hasil.sort(key=lambda x: x[0])
    return [(eid, krb) for _, eid, krb in hasil]


def jalankan_query_redis(r, query: str, anchor_id: int) -> tuple[object, int, float]:
    """Jalankan satu query v5 lewat redis-py tanpa pipeline."""
    mulai = time.perf_counter()
    if query == "Q1":
        raw = r.hgetall(f"glc:v5:ev:{anchor_id}")
        ms = (time.perf_counter() - mulai) * 1000.0
        hasil = {str(k): str(v) for k, v in raw.items()}
        return hasil, (1 if hasil else 0), ms
    if query == "Q2g":
        raw = r.zrevrange("glc:v5:top:fatal", 0, 9, withscores=True)
        ms = (time.perf_counter() - mulai) * 1000.0
        hasil = [(str(eid), int(round(score))) for eid, score in raw]
        return hasil, len(hasil), ms
    if query == "Q2n":
        raw = r.zrevrange("glc:v5:top:fatal:ID", 0, 9, withscores=True)
        ms = (time.perf_counter() - mulai) * 1000.0
        hasil = [(str(eid), int(round(score))) for eid, score in raw]
        return hasil, len(hasil), ms
    if query == "Q3":
        ringkas = r.hgetall("glc:v5:country:ID")
        terbaru = r.zrevrange("glc:v5:recent:ID", 0, 19)
        ms = (time.perf_counter() - mulai) * 1000.0
        hasil = normalisasi_q3_redis(ringkas, terbaru)
        return hasil, len(hasil["terbaru"]), ms
    raise ValueError(f"Query tidak dikenal: {query}")


def baca_tabel_spark(spark, storage: str, jalur: str):
    return spark.read.format("delta").load(jalur) if storage == "delta" else spark.read.parquet(jalur)


def jalankan_query_spark(spark, storage: str, jalur: str, query: str, anchor_id: int) -> tuple[object, int, float]:
    """Jalankan satu query v5 di Spark (Delta atau Parquet) termasuk collect()."""
    from pyspark.sql import functions as F

    mulai = time.perf_counter()
    df = baca_tabel_spark(spark, storage, jalur)
    if query == "Q1":
        rows = (
            df.filter(F.col("event_id") == anchor_id)
            .select(
                F.date_format("event_date", "yyyy-MM-dd HH:mm:ss").alias("tanggal"),
                "tahun",
                F.col("country_code").alias("kode"),
                F.col("country_name").alias("negara"),
                F.col("landslide_category").alias("kategori"),
                F.col("landslide_trigger").alias("pemicu"),
                F.col("landslide_size").alias("ukuran"),
                F.col("fatality_count").alias("korban"),
                F.col("latitude").alias("lat"),
                F.col("longitude").alias("lon"),
                F.col("event_title").alias("judul"),
            )
            .collect()
        )
        ms = (time.perf_counter() - mulai) * 1000.0
        hasil = normalisasi_ev_row(rows[0].asDict()) if rows else {}
        return hasil, len(rows), ms
    if query == "Q2g":
        rows = (
            df.filter(F.col("fatality_count").isNotNull())
            .select("event_id", "fatality_count")
            .orderBy(F.desc("fatality_count"), F.desc(F.col("event_id").cast("string")))
            .limit(10)
            .collect()
        )
        ms = (time.perf_counter() - mulai) * 1000.0
        hasil = [(str(r["event_id"]), int(r["fatality_count"])) for r in rows]
        return hasil, len(hasil), ms
    if query == "Q2n":
        rows = (
            df.filter((F.col("country_code") == "ID") & F.col("fatality_count").isNotNull())
            .select("event_id", "fatality_count")
            .orderBy(F.desc("fatality_count"), F.desc(F.col("event_id").cast("string")))
            .limit(10)
            .collect()
        )
        ms = (time.perf_counter() - mulai) * 1000.0
        hasil = [(str(r["event_id"]), int(r["fatality_count"])) for r in rows]
        return hasil, len(hasil), ms
    if query == "Q3":
        df_id = df.filter(F.col("country_code") == "ID")
        kol_pemicu = F.when(
            F.col("landslide_trigger").isNull() | (F.col("landslide_trigger") == ""),
            F.lit("kosong"),
        ).otherwise(F.col("landslide_trigger"))
        rows_pemicu = (
            df_id.groupBy(kol_pemicu.alias("pemicu"))
            .agg(F.count("*").alias("jumlah"), F.sum("fatality_count").alias("korban"))
            .collect()
        )
        rows_terbaru = (
            df_id.select("event_id", F.unix_timestamp("event_date").cast("long").alias("epoch_utc"))
            .orderBy(F.desc("epoch_utc"), F.desc(F.col("event_id").cast("string")))
            .limit(20)
            .collect()
        )
        ms = (time.perf_counter() - mulai) * 1000.0
        hasil = normalisasi_q3_spark(rows_pemicu, rows_terbaru)
        return hasil, len(hasil["terbaru"]), ms
    raise ValueError(f"Query tidak dikenal: {query}")


def periksa_kesamaan_tiga_storage(
    skenario: str,
    jawaban: dict[str, dict[str, object]],
    jalur_a4: Path | None = None,
) -> list[tuple[str, bool, str]]:
    """Periksa langkah 1: jawaban Q1 sampai Q3 sama di Redis, Delta, dan Parquet, serta kriteria S1."""
    hasil = []
    anchor_id = anchor_event_id(skenario)
    for q in DAFTAR_QUERY:
        j_r = jawaban["redis"][q]
        j_d = jawaban["delta"][q]
        j_p = jawaban["parquet"][q]
        sama_rd = j_r == j_d
        sama_dp = j_d == j_p
        tidak_kosong = bool(j_r) and bool(j_d) and bool(j_p)
        ok = sama_rd and sama_dp and tidak_kosong
        hasil.append((
            f"K1 {q} sama di tiga storage",
            ok,
            f"redis==delta:{sama_rd} delta==parquet:{sama_dp} tidak_kosong:{tidak_kosong}",
        ))

    q1_korban_str = jawaban["delta"]["Q1"].get("korban") if isinstance(jawaban["delta"]["Q1"], dict) else None
    q1_korban = int(q1_korban_str) if q1_korban_str is not None else None
    target_korban = korban_q1_acuan(skenario)
    hasil.append((
        f"K2 Q1 {skenario} korban untuk {anchor_id}",
        q1_korban == target_korban,
        f"terbaca={q1_korban} target={target_korban}",
    ))

    if skenario == "s1":
        p_a4 = jalur_a4 if jalur_a4 is not None else (config.RESULTS_DIR / "analitik" / "a4.csv")
        if p_a4.is_file():
            acuan_g = muat_acuan_a4_v5(p_a4, "global")
            acuan_id = muat_acuan_a4_v5(p_a4, "ID")
            hasil.append((
                "K3 Q2g S1 sama dengan A4 v5",
                jawaban["delta"]["Q2g"] == acuan_g and jawaban["redis"]["Q2g"] == acuan_g,
                f"jumlah={len(jawaban['delta']['Q2g'])} acuan={len(acuan_g)} cocok_delta={jawaban['delta']['Q2g'] == acuan_g}",
            ))
            hasil.append((
                "K3 Q2n S1 sama dengan A4 v5 ID",
                jawaban["delta"]["Q2n"] == acuan_id and jawaban["redis"]["Q2n"] == acuan_id,
                f"jumlah={len(jawaban['delta']['Q2n'])} acuan={len(acuan_id)} cocok_delta={jawaban['delta']['Q2n'] == acuan_id}",
            ))
        else:
            hasil.append(("K3 berkas acuan A4 v5 ada", False, f"tidak ditemukan: {p_a4}"))
    return hasil


def periksa_q1_q3_csv(jalur: Path) -> list[tuple[str, bool, str]]:
    """Periksa kelengkapan dan konsistensi results/q1_q3.csv (C44)."""
    p = Path(jalur)
    if not p.is_file():
        return [("C44 berkas q1_q3.csv", False, f"berkas tidak ada: {p}")]

    with p.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        rows = list(reader)

    kolom_wajib = catat.KOLOM_RESULTS["q1_q3.csv"]
    if header != kolom_wajib or not rows:
        return [("C44 berkas q1_q3.csv", False, f"header_cocok={header == kolom_wajib} baris={len(rows)}")]

    hitung_hangat: dict[tuple[str, str, str], int] = defaultdict(int)
    hitung_dingin: dict[tuple[str, str, str], int] = defaultdict(int)
    hitung_startup: dict[tuple[str, str], int] = defaultdict(int)
    ms_buruk = []
    cache_buruk = []
    query_buruk = []

    for idx, r in enumerate(rows, 2):
        q = r["query"]
        c = r["cache"]
        if q not in DAFTAR_QUERY:
            query_buruk.append((idx, q))
        if c not in ("startup", "pemanasan", "hangat", "dingin"):
            cache_buruk.append((idx, c))
        if float(r["ms"]) <= 0:
            ms_buruk.append(idx)
        if c == "hangat":
            hitung_hangat[(r["skenario"], r["storage"], q)] += 1
        elif c == "dingin":
            hitung_dingin[(r["skenario"], r["storage"], q)] += 1
        elif c == "startup":
            hitung_startup[(r["skenario"], r["storage"])] += 1

    kurang_hangat = []
    total_hangat = 0
    for s in FAKTOR_SKENARIO:
        for st in STORAGE_Q13:
            for q in DAFTAR_QUERY:
                got = hitung_hangat[(s, st, q)]
                total_hangat += got
                if got != 10:
                    kurang_hangat.append(f"{s}/{st}/{q}={got}")

    kurang_dingin = []
    total_dingin = 0
    for s in FAKTOR_SKENARIO:
        for st in STORAGE_SPARK:
            for q in DAFTAR_QUERY:
                got = hitung_dingin[(s, st, q)]
                total_dingin += got
                if got != 3:
                    kurang_dingin.append(f"{s}/{st}/{q}={got}")

    kurang_startup = []
    total_startup = 0
    for s in FAKTOR_SKENARIO:
        for st in STORAGE_SPARK:
            got = hitung_startup[(s, st)]
            total_startup += got
            if got < 1:
                kurang_startup.append(f"{s}/{st}={got}")

    return [
        (
            "K4 kelengkapan hangat (480 baris)",
            len(kurang_hangat) == 0 and total_hangat == 480,
            f"total={total_hangat} kurang={kurang_hangat[:5]}",
        ),
        (
            "K5 kelengkapan dingin (96 baris)",
            len(kurang_dingin) == 0 and total_dingin == 96,
            f"total={total_dingin} kurang={kurang_dingin[:5]}",
        ),
        (
            "K6 startup minimal satu per skenario dan storage Spark",
            len(kurang_startup) == 0,
            f"total_startup={total_startup} kurang={kurang_startup[:5]}",
        ),
        (
            "K7 semua ms positif serta query dan cache sah",
            len(ms_buruk) == 0 and len(query_buruk) == 0 and len(cache_buruk) == 0,
            f"ms_buruk={len(ms_buruk)} query_buruk={len(query_buruk)} cache_buruk={len(cache_buruk)}",
        ),
    ]


def kepala_komit() -> str:
    dari_env = os.getenv("KOMIT_SUMBER", "").strip()
    if dari_env:
        return dari_env
    if shutil.which("git"):
        r = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True)
        if r.returncode == 0 and r.stdout.strip():
            return r.stdout.strip()
    return "tidak tersedia di container"


def kumpulkan_jawaban_spark(spark, storage: str, jalur: str, anchor_id: int) -> dict[str, object]:
    out = {}
    for q in DAFTAR_QUERY:
        hasil, _, _ = jalankan_query_spark(spark, storage, jalur, q, anchor_id)
        out[q] = hasil
    return out


def kumpulkan_jawaban_redis(r, anchor_id: int) -> dict[str, object]:
    out = {}
    for q in DAFTAR_QUERY:
        hasil, _, _ = jalankan_query_redis(r, q, anchor_id)
        out[q] = hasil
    return out


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Benchmark Q1 sampai Q3 pada v5 (Redis, Delta, Parquet).")
    p.add_argument("--skenario", choices=list(FAKTOR_SKENARIO))
    p.add_argument("--storage", choices=list(STORAGE_Q13))
    p.add_argument("--cache", choices=list(CACHE_Q13))
    p.add_argument("--ulangan", type=int, help="Jumlah ulangan hangat (bawaan 10)")
    p.add_argument("--ulangan-ke", type=int, default=1, help="Nomor ulangan untuk mode --cache dingin (1 sampai 3)")
    p.add_argument("--catat", action="store_true", help="Tulis hasil pengukuran ke results/q1_q3.csv")
    p.add_argument("--periksa", type=Path, help="Periksa berkas results/q1_q3.csv (C44)")
    p.add_argument("--log", type=Path, help="Salin keluaran ke berkas log (tidak boleh di results/)")
    a = p.parse_args(argv)

    if not a.periksa and not (a.skenario and a.storage and a.cache):
        p.error("Wajib memberikan --skenario, --storage, dan --cache, atau --periksa")
    if a.storage == "redis" and a.cache == "dingin":
        p.error("Mode --cache dingin hanya berlaku untuk delta dan parquet")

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
        cetak("# Pelaksana Project Lead bersama asisten, peran Performance Analyst dan Storage Engineer A")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python benchmark/q1_q3.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")
        for name in ("benchmark/q1_q3.py", "common/config.py", "common/spark.py", "benchmark/catat.py"):
            cetak(f"# SHA256 kode {name} {sha256_berkas(ROOT / name)}")

        if a.periksa:
            hasil = periksa_q1_q3_csv(a.periksa)
            for nama, ok, rincian in hasil:
                cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {rincian}")
            kode = 0 if all(ok for _, ok, _ in hasil) else 1
            return kode

        try:
            validasi_db_uas(config.REDIS_DB_UAS)
            validasi_uas_root(config.UAS_ROOT)
        except ValueError as e:
            cetak(f"[ GAGAL ] {e}")
            kode = 2
            return kode

        import redis
        from common.spark import buat_spark, jalur_ada

        jalur_delta = config.jalur_skenario(a.skenario, "delta")
        jalur_parquet = config.jalur_skenario(a.skenario, "parquet")
        jalur_target = jalur_delta if a.storage == "delta" else jalur_parquet
        anchor_id = anchor_event_id(a.skenario)
        params = parameter_query(a.skenario)

        cetak(f"# Skenario={a.skenario} storage={a.storage} cache={a.cache} anchor_event_id={anchor_id}")
        cetak(f"# Sumber Delta={jalur_delta} Parquet={jalur_parquet} Redis=db{config.REDIS_DB_UAS} glc:v5")

        r = redis.Redis(host=config.REDIS_HOST, port=config.REDIS_PORT, db=config.REDIS_DB_UAS, decode_responses=True)
        catatan_baris = []

        if a.storage == "redis":
            # Langkah 1: verifikasi jawaban sama di tiga storage sebelum mengukur Redis.
            spark = buat_spark(f"Q13-cek-{a.skenario}", delta=True)
            if not jalur_ada(spark, jalur_delta) or not jalur_ada(spark, jalur_parquet):
                cetak(f"[ GAGAL ] Tabel Delta atau Parquet tidak ditemukan: {jalur_delta}, {jalur_parquet}")
                kode = 1
                return kode
            jawaban = {
                "redis": kumpulkan_jawaban_redis(r, anchor_id),
                "delta": kumpulkan_jawaban_spark(spark, "delta", jalur_delta, anchor_id),
                "parquet": kumpulkan_jawaban_spark(spark, "parquet", jalur_parquet, anchor_id),
            }
            spark.stop()
            spark = None

            hasil_cek = periksa_kesamaan_tiga_storage(a.skenario, jawaban)
            for nama, ok, rincian in hasil_cek:
                cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} {a.storage} {a.cache} {nama}: {rincian}")
            if not all(ok for _, ok, _ in hasil_cek):
                cetak("# Langkah 1 GAGAL: tidak menjalankan pengukuran dan tidak menulis results/q1_q3.csv")
                kode = 1
                return kode

            # Pengukuran Redis murni tanpa pipeline (Spark sudah dihentikan).
            n_ulang = a.ulangan if a.ulangan is not None else 10
            for q in DAFTAR_QUERY:
                _, n_warm, ms_warm = jalankan_query_redis(r, q, anchor_id)
                waktu_w = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                cetak(f"# {q} pemanasan: ms={ms_warm:.3f} baris_hasil={n_warm}")
                catatan_baris.append({
                    "waktu_utc": waktu_w,
                    "skenario": a.skenario,
                    "storage": "redis",
                    "query": q,
                    "parameter": params[q],
                    "cache": "pemanasan",
                    "ulangan": 1,
                    "ms": ms_warm,
                    "baris_hasil": n_warm,
                })
                for i in range(1, n_ulang + 1):
                    _, n_res, ms = jalankan_query_redis(r, q, anchor_id)
                    waktu_i = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                    cetak(f"# {q} hangat {i}/{n_ulang}: ms={ms:.3f} baris_hasil={n_res}")
                    catatan_baris.append({
                        "waktu_utc": waktu_i,
                        "skenario": a.skenario,
                        "storage": "redis",
                        "query": q,
                        "parameter": params[q],
                        "cache": "hangat",
                        "ulangan": i,
                        "ms": ms,
                        "baris_hasil": n_res,
                    })

        elif a.cache == "hangat":
            # Ukur startup Spark dari buat_spark sampai aksi pertama selesai.
            mulai_startup = time.perf_counter()
            spark = buat_spark(f"Q13-{a.storage}-{a.skenario}-hangat", delta=True)
            _ = spark.range(1).count()
            ms_startup = (time.perf_counter() - mulai_startup) * 1000.0
            waktu_st = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            cetak(f"# startup Spark: ms={ms_startup:.3f}")
            catatan_baris.append({
                "waktu_utc": waktu_st,
                "skenario": a.skenario,
                "storage": a.storage,
                "query": "Q1",
                "parameter": params["Q1"],
                "cache": "startup",
                "ulangan": 1,
                "ms": ms_startup,
                "baris_hasil": 1,
            })

            if not jalur_ada(spark, jalur_delta) or not jalur_ada(spark, jalur_parquet):
                cetak(f"[ GAGAL ] Tabel Delta atau Parquet tidak ditemukan: {jalur_delta}, {jalur_parquet}")
                kode = 1
                return kode

            # Langkah 1: verifikasi jawaban sama di tiga storage sebelum mengukur.
            jawaban = {
                "redis": kumpulkan_jawaban_redis(r, anchor_id),
                "delta": kumpulkan_jawaban_spark(spark, "delta", jalur_delta, anchor_id),
                "parquet": kumpulkan_jawaban_spark(spark, "parquet", jalur_parquet, anchor_id),
            }
            hasil_cek = periksa_kesamaan_tiga_storage(a.skenario, jawaban)
            for nama, ok, rincian in hasil_cek:
                cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} {a.storage} {a.cache} {nama}: {rincian}")
            if not all(ok for _, ok, _ in hasil_cek):
                cetak("# Langkah 1 GAGAL: tidak menjalankan pengukuran dan tidak menulis results/q1_q3.csv")
                kode = 1
                return kode

            n_ulang = a.ulangan if a.ulangan is not None else 10
            for q in DAFTAR_QUERY:
                _, n_warm, ms_warm = jalankan_query_spark(spark, a.storage, jalur_target, q, anchor_id)
                waktu_w = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                cetak(f"# {q} pemanasan: ms={ms_warm:.3f} baris_hasil={n_warm}")
                catatan_baris.append({
                    "waktu_utc": waktu_w,
                    "skenario": a.skenario,
                    "storage": a.storage,
                    "query": q,
                    "parameter": params[q],
                    "cache": "pemanasan",
                    "ulangan": 1,
                    "ms": ms_warm,
                    "baris_hasil": n_warm,
                })
                for i in range(1, n_ulang + 1):
                    _, n_res, ms = jalankan_query_spark(spark, a.storage, jalur_target, q, anchor_id)
                    waktu_i = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                    cetak(f"# {q} hangat {i}/{n_ulang}: ms={ms:.3f} baris_hasil={n_res}")
                    catatan_baris.append({
                        "waktu_utc": waktu_i,
                        "skenario": a.skenario,
                        "storage": a.storage,
                        "query": q,
                        "parameter": params[q],
                        "cache": "hangat",
                        "ulangan": i,
                        "ms": ms,
                        "baris_hasil": n_res,
                    })

        else:
            # Mode cache dingin: ukur startup dan empat query dingin dulu sebelum menyentuh pembanding,
            # lalu jalankan langkah 1 sebelum menulis apa pun ke results/q1_q3.csv.
            mulai_startup = time.perf_counter()
            spark = buat_spark(f"Q13-{a.storage}-{a.skenario}-dingin-{a.ulangan_ke}", delta=True)
            _ = spark.range(1).count()
            ms_startup = (time.perf_counter() - mulai_startup) * 1000.0
            waktu_st = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            cetak(f"# startup Spark dingin ulangan_ke={a.ulangan_ke}: ms={ms_startup:.3f}")
            catatan_baris.append({
                "waktu_utc": waktu_st,
                "skenario": a.skenario,
                "storage": a.storage,
                "query": "Q1",
                "parameter": params["Q1"],
                "cache": "startup",
                "ulangan": a.ulangan_ke,
                "ms": ms_startup,
                "baris_hasil": 1,
            })

            if not jalur_ada(spark, jalur_delta) or not jalur_ada(spark, jalur_parquet):
                cetak(f"[ GAGAL ] Tabel Delta atau Parquet tidak ditemukan: {jalur_delta}, {jalur_parquet}")
                kode = 1
                return kode

            jawaban_target = {}
            for q in DAFTAR_QUERY:
                hasil_q, n_res, ms = jalankan_query_spark(spark, a.storage, jalur_target, q, anchor_id)
                waktu_i = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                cetak(f"# {q} dingin ulangan_ke={a.ulangan_ke}: ms={ms:.3f} baris_hasil={n_res}")
                jawaban_target[q] = hasil_q
                catatan_baris.append({
                    "waktu_utc": waktu_i,
                    "skenario": a.skenario,
                    "storage": a.storage,
                    "query": q,
                    "parameter": params[q],
                    "cache": "dingin",
                    "ulangan": a.ulangan_ke,
                    "ms": ms,
                    "baris_hasil": n_res,
                })

            storage_lain = "parquet" if a.storage == "delta" else "delta"
            jalur_lain = jalur_parquet if storage_lain == "parquet" else jalur_delta
            jawaban = {
                "redis": kumpulkan_jawaban_redis(r, anchor_id),
                a.storage: jawaban_target,
                storage_lain: kumpulkan_jawaban_spark(spark, storage_lain, jalur_lain, anchor_id),
            }
            hasil_cek = periksa_kesamaan_tiga_storage(a.skenario, jawaban)
            for nama, ok, rincian in hasil_cek:
                cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} {a.storage} {a.cache} {nama}: {rincian}")
            if not all(ok for _, ok, _ in hasil_cek):
                cetak("# Langkah 1 GAGAL: tidak menulis results/q1_q3.csv")
                kode = 1
                return kode

        if a.catat:
            for item in catatan_baris:
                catat.tambah_baris("q1_q3.csv", item)
            cetak(f"# Tercatat {len(catatan_baris)} baris di results/q1_q3.csv")

        kode = 0
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        if spark is not None:
            spark.stop()
        cetak(f"KESIMPULAN Q1_Q3: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
