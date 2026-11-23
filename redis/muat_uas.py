"""Pemuat Redis UAS dari tabel Delta per skenario dan versi (T6, Storage Engineer A).

Jalankan dari akar repositori di container spark (jangan dengan `python -m`, lihat D11):
    docker compose exec -T spark python redis/muat_uas.py --skenario s4 --versi 0 --ulangan 3 --catat --log docs/bukti/uas/T6_s4_v0.log

Menulis kunci UAS bagian 2.5 ke Redis database REDIS_DB_UAS (bawaan 1, menolak 0).
Kode keluar: 0 lulus, 1 gagal, 2 ditolak karena prasyarat atau konfigurasi tidak sah.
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

from common import config
from common.kolom import FAKTOR_SKENARIO, JUMLAH_ANGGOTA_ZSET_DIHARAPKAN, JUMLAH_RECORD_DIHARAPKAN

# Angka acuan dari rencana implementasi bagian 2.1, 2.5, dan Lampiran B.
TOTAL_KORBAN_ASLI_ACUAN = 31061
JUMLAH_NEGARA_V0_ACUAN = 141  # 140 kode negara dan XX
ID_JUMLAH_V0_ACUAN = 355
ID_KORBAN_V0_ACUAN = 1697
KUBUS_V0_ACUAN = 4341
AKURASI_V0_ACUAN = 569
BATAS_MEMORI_BYTE = 3_500_000_000  # 3,5 GB (batas container 4 GB, D24, T6 langkah 7)
UKURAN_BATCH_PIPA = 1000
SELANG_CEK_MEMORI = 50000
ANCHOR_EVENT_ID = 4924

# Urutan field HASH ringkas glc:v{n}:ev:{event_id} sesuai rencana implementasi bagian 2.5.
PEMETAAN_EV = (
    ("tanggal", "tanggal_str"),
    ("tahun", "tahun"),
    ("kode", "country_code"),
    ("negara", "country_name"),
    ("kategori", "landslide_category"),
    ("pemicu", "landslide_trigger"),
    ("ukuran", "landslide_size"),
    ("korban", "fatality_count"),
    ("lat", "latitude"),
    ("lon", "longitude"),
    ("judul", "event_title"),
)


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


def validasi_db_uas(db: int) -> None:
    """Tolak menulis ke database 0 agar kunci UTS tidak pernah tersentuh (T6 langkah 1)."""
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


def kosong(nilai) -> bool:
    return nilai is None or nilai == ""


def kode_negara_aman(nilai) -> str:
    return "XX" if kosong(nilai) else str(nilai)


def pemicu_aman(nilai) -> str:
    return "kosong" if kosong(nilai) else str(nilai)


def buat_mapping_ev(baris: dict) -> dict[str, str]:
    """Bangun dict field HASH glc:v{n}:ev:{event_id}. Nilai kosong tidak disimpan (D4)."""
    hasil = {}
    for field_redis, kol in PEMETAAN_EV:
        val = baris.get(kol)
        if not kosong(val):
            hasil[field_redis] = str(val)
    return hasil


def hapus_kunci_versi(r, versi: int, ukuran_batch: int = UKURAN_BATCH_PIPA) -> int:
    """UNLINK semua kunci glc:v{versi}:* dengan SCAN (bukan KEYS). Tidak menghapus glc:current."""
    awalan = f"glc:v{versi}:*"
    dihapus = 0
    batch = []
    for kunci in r.scan_iter(match=awalan, count=ukuran_batch):
        batch.append(kunci)
        if len(batch) >= ukuran_batch:
            dihapus += int(r.unlink(*batch))
            batch = []
    if batch:
        dihapus += int(r.unlink(*batch))
    return dihapus


def periksa_batas_memori(r, batas_byte: int = BATAS_MEMORI_BYTE) -> int:
    used = int(r.info("memory")["used_memory"])
    if used > batas_byte:
        raise MemoryError(
            f"used_memory Redis {used} byte melewati batas {batas_byte} byte (T6 langkah 7)"
        )
    return used


def tulis_dari_iterator(r, versi: int, baris_iter, batas_byte: int = BATAS_MEMORI_BYTE) -> tuple[int, int]:
    """Alirkan baris ke Redis lewat pipeline per 1.000 baris tanpa collect() di driver."""
    prefix = f"glc:v{versi}"
    kunci_top_global = f"{prefix}:top:fatal"

    ringkas_negara = defaultdict(lambda: {"jumlah": 0, "korban": 0, "pemicu": defaultdict(int)})
    pipa = r.pipeline(transaction=False)
    z_top_global: dict[str, float] = {}
    z_top_negara: dict[str, dict[str, float]] = defaultdict(dict)
    z_recent_negara: dict[str, dict[str, float]] = defaultdict(dict)

    total_baris = 0
    total_berkorban = 0

    def kirim_batch() -> None:
        if z_top_global:
            pipa.zadd(kunci_top_global, z_top_global)
            z_top_global.clear()
        for kd, anggota in z_top_negara.items():
            pipa.zadd(f"{prefix}:top:fatal:{kd}", anggota)
        z_top_negara.clear()
        for kd, anggota in z_recent_negara.items():
            pipa.zadd(f"{prefix}:recent:{kd}", anggota)
        z_recent_negara.clear()
        pipa.execute()

    for baris in baris_iter:
        eid = str(baris["event_id"])
        kd = kode_negara_aman(baris.get("country_code"))
        pemicu = pemicu_aman(baris.get("landslide_trigger"))
        ev_map = buat_mapping_ev(baris)

        pipa.hset(f"{prefix}:ev:{eid}", mapping=ev_map)

        epoch = float(baris["epoch_utc"])
        z_recent_negara[kd][eid] = epoch

        stat = ringkas_negara[kd]
        stat["jumlah"] += 1
        stat["pemicu"][pemicu] += 1

        korban = baris.get("fatality_count")
        if korban is not None:
            korban_int = int(korban)
            skor = float(korban_int)
            z_top_global[eid] = skor
            z_top_negara[kd][eid] = skor
            stat["korban"] += korban_int
            total_berkorban += 1

        total_baris += 1
        if total_baris % UKURAN_BATCH_PIPA == 0:
            kirim_batch()
        if total_baris % SELANG_CEK_MEMORI == 0:
            periksa_batas_memori(r, batas_byte=batas_byte)

    if total_baris % UKURAN_BATCH_PIPA != 0:
        kirim_batch()

    # Tulis HASH ringkasan per negara glc:v{versi}:country:{kode}.
    for kd, stat in ringkas_negara.items():
        mapping = {
            "jumlah": str(stat["jumlah"]),
            "korban": str(stat["korban"]),
        }
        for nama_pemicu, cnt in stat["pemicu"].items():
            mapping[f"pemicu:{nama_pemicu}"] = str(cnt)
        pipa.hset(f"{prefix}:country:{kd}", mapping=mapping)
    pipa.execute()

    periksa_batas_memori(r, batas_byte=batas_byte)
    return total_baris, total_berkorban


def jalur_agregat(kode: str) -> str:
    return f"{config.HDFS_URI.rstrip('/')}/{config.AGREGAT_ROOT.lstrip('/')}/{kode}"


def tulis_agregat(spark, r, versi: int) -> dict[str, int]:
    """Tulis kunci agregat S1 dari /glc/agregat ke Redis (dipanggil hanya dengan --agregat)."""
    from pyspark.sql import functions as F
    from common.spark import jalur_ada

    label_v = f"v{versi}"
    prefix = f"glc:v{versi}"
    pipa = r.pipeline(transaction=False)
    tercatat = {}

    # 1. kubus: field tahun|bulan|kode|kategori|pemicu -> jumlah|korban|berkorban|terisi
    uri_kubus = jalur_agregat("kubus")
    if not jalur_ada(spark, uri_kubus):
        raise FileNotFoundError(f"Tabel agregat tidak ditemukan: {uri_kubus}")
    df_kubus = spark.read.format("delta").load(uri_kubus).filter(F.col("versi") == label_v)
    n_kubus = 0
    batch_map = {}
    for row in df_kubus.toLocalIterator():
        kunci_f = f"{row['tahun']}|{row['bulan']}|{row['kode']}|{row['kategori']}|{row['pemicu']}"
        nilai_f = f"{int(row['jumlah'])}|{int(row['korban'])}|{int(row['berkorban'])}|{int(row['terisi'])}"
        batch_map[kunci_f] = nilai_f
        n_kubus += 1
        if len(batch_map) >= UKURAN_BATCH_PIPA:
            pipa.hset(f"{prefix}:kubus", mapping=batch_map)
            pipa.execute()
            batch_map.clear()
    if batch_map:
        pipa.hset(f"{prefix}:kubus", mapping=batch_map)
        pipa.execute()
    tercatat["kubus"] = n_kubus

    # 2. sumber:tahun dari tabel b2
    uri_b2 = jalur_agregat("b2")
    if not jalur_ada(spark, uri_b2):
        raise FileNotFoundError(f"Tabel agregat tidak ditemukan: {uri_b2}")
    df_b2 = spark.read.format("delta").load(uri_b2).filter(F.col("versi") == label_v)
    map_b2 = {str(row["tahun"]): str(int(row["sumber"])) for row in df_b2.collect()}
    if map_b2:
        pipa.hset(f"{prefix}:sumber:tahun", mapping=map_b2)
        pipa.execute()
    tercatat["sumber_tahun"] = len(map_b2)

    # 3. akurasi: field kode|location_accuracy -> jumlah
    uri_ak = jalur_agregat("akurasi")
    if not jalur_ada(spark, uri_ak):
        raise FileNotFoundError(f"Tabel agregat tidak ditemukan: {uri_ak}")
    df_ak = spark.read.format("delta").load(uri_ak).filter(F.col("versi") == label_v)
    map_ak = {f"{row['kode']}|{row['akurasi']}": str(int(row["jumlah"])) for row in df_ak.collect()}
    if map_ak:
        pipa.hset(f"{prefix}:akurasi", mapping=map_ak)
        pipa.execute()
    tercatat["akurasi"] = len(map_ak)

    # 4. selisih v0:v5 dari b3 bila tabel b3 sudah ada
    uri_b3 = jalur_agregat("b3")
    if jalur_ada(spark, uri_b3):
        df_b3 = spark.read.format("delta").load(uri_b3)
        map_b3 = {}
        for row in df_b3.collect():
            ukuran = str(row["ukuran"])
            if ukuran == "baris_berubah":
                map_b3["baris_berubah"] = str(int(row["selisih"]))
            else:
                map_b3[f"{ukuran}_v0"] = str(int(row["nilai_v0"]))
                map_b3[f"{ukuran}_v5"] = str(int(row["nilai_v5"]))
        if map_b3:
            r.unlink("glc:selisih:v0:v5")
            r.hset("glc:selisih:v0:v5", mapping=map_b3)
        tercatat["selisih"] = len(map_b3)
    return tercatat


def siapkan_df_delta(spark, jalur_delta: str, versi: int):
    from pyspark.sql import functions as F
    df = spark.read.format("delta").option("versionAsOf", versi).load(jalur_delta)
    return df.select(
        "event_id",
        F.date_format("event_date", "yyyy-MM-dd HH:mm:ss").alias("tanggal_str"),
        F.unix_timestamp("event_date").cast("long").alias("epoch_utc"),
        "tahun",
        "country_code",
        "country_name",
        "landslide_category",
        "landslide_trigger",
        "landslide_size",
        "fatality_count",
        "latitude",
        "longitude",
        "event_title",
    )


def hitung_kunci_pola(r, pola: str) -> int:
    return sum(1 for _ in r.scan_iter(match=pola, count=UKURAN_BATCH_PIPA))


def pilih_sampel_delta(df, jumlah: int = 20, anchor_id: int = ANCHOR_EVENT_ID) -> list[dict]:
    """Ambil 20 baris acak deterministik (selalu menyertakan anchor_id jika ada) tanpa collect() penuh."""
    from pyspark.sql import functions as F
    baris_anchor = [r.asDict() for r in df.filter(F.col("event_id") == anchor_id).limit(1).collect()]
    sisa = jumlah - len(baris_anchor)
    baris_lain = [
        r.asDict()
        for r in (
            df.filter(F.col("event_id") != anchor_id)
            .orderBy(F.xxhash64(F.col("event_id"), F.lit(42)))
            .limit(sisa)
            .collect()
        )
    ]
    return baris_anchor + baris_lain


def periksa_ukuran_csv(ukuran_csv: Path, skenario: str, tahap: str) -> tuple[bool, str]:
    if not ukuran_csv.is_file():
        return False, f"berkas tidak ada: {ukuran_csv}"
    with ukuran_csv.open(encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    cocok = [
        r for r in rows
        if r.get("skenario") == skenario and r.get("storage") == "redis" and r.get("tahap") == tahap
    ]
    ok = bool(cocok) and all(int(r["byte_total"]) > 0 and int(r["jumlah_kunci"]) > 0 for r in cocok)
    terakhir = cocok[-1]["byte_total"] if cocok else "tidak ada"
    return ok, f"baris_sesuai={len(cocok)} byte_total_terakhir={terakhir}"


def ukuran_berkas_hdfs(spark, uri: str) -> int:
    from common.spark import _sistem_berkas
    fs, p = _sistem_berkas(spark, uri)
    return int(fs.getFileStatus(p).getLen())


def verifikasi_redis(
    spark,
    r,
    df_delta,
    skenario: str,
    versi: int,
    agregat: bool,
    db0_sebelum: int,
    db0_sesudah: int,
    jadikan_aktif: bool,
    current_sebelum,
) -> list[tuple[str, bool, str]]:
    from pyspark.sql import functions as F

    faktor = FAKTOR_SKENARIO[skenario]
    prefix = f"glc:v{versi}"
    target_baris = JUMLAH_RECORD_DIHARAPKAN * faktor

    ringkas = df_delta.agg(
        F.count("*").alias("baris"),
        F.sum(F.when(F.col("fatality_count").isNotNull(), 1).otherwise(0)).alias("berkorban"),
        F.sum("fatality_count").alias("total_korban"),
        F.countDistinct(F.coalesce(F.col("country_code"), F.lit("XX"))).alias("jumlah_negara"),
        F.sum(F.when(F.col("country_code") == "ID", 1).otherwise(0)).alias("id_jumlah"),
        F.sum(F.when(F.col("country_code") == "ID", F.col("fatality_count")).otherwise(0)).alias("id_korban"),
    ).first()

    target_berkorban = int(ringkas["berkorban"] or 0)
    target_negara = int(ringkas["jumlah_negara"] or 0)
    target_id_jumlah = int(ringkas["id_jumlah"] or 0)
    target_id_korban = int(ringkas["id_korban"] or 0)

    hasil = []

    n_ev = hitung_kunci_pola(r, f"{prefix}:ev:*")
    hasil.append(("K1 jumlah HASH ev", n_ev == target_baris, f"terbaca={n_ev} target={target_baris}"))

    n_zcard = int(r.zcard(f"{prefix}:top:fatal"))
    target_z_acuan = JUMLAH_ANGGOTA_ZSET_DIHARAPKAN * faktor if versi == 0 else target_berkorban
    hasil.append((
        "K2 ZCARD top:fatal",
        n_zcard == target_berkorban and n_zcard == target_z_acuan,
        f"terbaca={n_zcard} target_delta={target_berkorban} target_acuan={target_z_acuan}",
    ))

    n_country = hitung_kunci_pola(r, f"{prefix}:country:*")
    ok_country = n_country == target_negara and (versi != 0 or n_country == JUMLAH_NEGARA_V0_ACUAN)
    hasil.append(("K3 kunci country", ok_country, f"terbaca={n_country} target={target_negara}"))

    id_jumlah = r.hget(f"{prefix}:country:ID", "jumlah")
    id_korban = r.hget(f"{prefix}:country:ID", "korban")
    ok_id = (
        id_jumlah is not None
        and id_korban is not None
        and int(id_jumlah) == target_id_jumlah
        and int(id_korban) == target_id_korban
        and (versi != 0 or (int(id_jumlah) == ID_JUMLAH_V0_ACUAN * faktor and int(id_korban) == ID_KORBAN_V0_ACUAN * faktor))
    )
    hasil.append((
        "K4 ringkasan country:ID",
        ok_id,
        f"jumlah={id_jumlah} (target {target_id_jumlah}) korban={id_korban} (target {target_id_korban})",
    ))

    if agregat:
        n_kubus = int(r.hlen(f"{prefix}:kubus"))
        n_akurasi = int(r.hlen(f"{prefix}:akurasi"))
        n_sumber = int(r.hlen(f"{prefix}:sumber:tahun"))
        ok_ag = n_kubus > 0 and n_akurasi > 0 and n_sumber > 0
        if versi == 0:
            ok_ag = ok_ag and n_kubus == KUBUS_V0_ACUAN and n_akurasi == AKURASI_V0_ACUAN
        hasil.append((
            "K5 kunci agregat",
            ok_ag,
            f"kubus={n_kubus} akurasi={n_akurasi} sumber_tahun={n_sumber}",
        ))

    sampel = pilih_sampel_delta(df_delta, jumlah=20)
    pipa = r.pipeline(transaction=False)
    for row in sampel:
        pipa.hgetall(f"{prefix}:ev:{row['event_id']}")
    isi_redis = pipa.execute()
    salah = []
    for row, aktual in zip(sampel, isi_redis):
        harapan = buat_mapping_ev(row)
        if aktual != harapan:
            salah.append(row["event_id"])
    hasil.append((
        "K6 isi 20 HASH acak sama dengan Delta",
        len(sampel) == 20 and len(salah) == 0,
        f"diperiksa={len(sampel)} salah={len(salah)} contoh_salah={salah[:5]}",
    ))

    if not jadikan_aktif:
        current_kini = r.get(config.KUNCI_VERSI)
        hasil.append((
            "K7 glc:current tidak berubah tanpa --jadikan-aktif",
            current_kini == current_sebelum,
            f"sebelum={current_sebelum!r} sesudah={current_kini!r}",
        ))

    hasil.append((
        "K8 database UTS (db 0) tidak tersentuh",
        db0_sebelum == db0_sesudah,
        f"db0_sebelum={db0_sebelum} db0_sesudah={db0_sesudah}",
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
    p = argparse.ArgumentParser(description="Muat tabel Delta skenario UAS ke Redis database UAS.")
    p.add_argument("--skenario", choices=list(FAKTOR_SKENARIO), required=True)
    p.add_argument("--versi", type=int, choices=[0, 5], required=True)
    p.add_argument("--agregat", action="store_true", help="Muat kunci agregat dari /glc/agregat (hanya S1)")
    p.add_argument("--jadikan-aktif", action="store_true", help="Tulis glc:current paling akhir bila verifikasi lulus")
    p.add_argument("--ulangan", type=int, default=1, help="Jumlah ulangan muat L1 (bawaan 1)")
    p.add_argument("--catat", action="store_true", help="Catat L1 ke results/load.csv dan memori ke results/ukuran.csv")
    p.add_argument("--hanya-periksa", action="store_true", help="Verifikasi isi Redis terhadap Delta tanpa menulis ulang")
    p.add_argument("--log", type=Path, help="Salin keluaran ke berkas log (tidak boleh di results/)")
    p.add_argument("--catatan", default="", help="Catatan opsional untuk results/load.csv")
    a = p.parse_args(argv)

    if a.ulangan < 1:
        p.error("--ulangan minimal 1")
    if a.agregat and a.skenario != "s1":
        p.error("--agregat hanya berlaku untuk skenario s1")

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
            validasi_db_uas(config.REDIS_DB_UAS)
            validasi_uas_root(config.UAS_ROOT)
        except ValueError as e:
            cetak(f"[ GAGAL ] {e}")
            kode = 2
            return kode

        jalur_delta = config.jalur_skenario(a.skenario, "delta")
        jalur_csv = config.jalur_skenario(a.skenario, "csv/data.csv")
        tahap = f"v{a.versi}"

        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Storage Engineer A")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python redis/muat_uas.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")
        for name in ("redis/muat_uas.py", "common/config.py", "common/kolom.py", "common/spark.py"):
            cetak(f"# SHA256 kode {name} {sha256_berkas(ROOT / name)}")
        cetak(f"# Sumber {jalur_delta} versionAsOf={a.versi}")
        cetak(f"# Tujuan Redis {config.REDIS_HOST}:{config.REDIS_PORT} db={config.REDIS_DB_UAS}")

        import redis
        from benchmark import catat
        from common.spark import buat_spark, jalur_ada

        r = redis.Redis(host=config.REDIS_HOST, port=config.REDIS_PORT, db=config.REDIS_DB_UAS, decode_responses=True)
        r_uts = redis.Redis(host=config.REDIS_HOST, port=config.REDIS_PORT, db=0, decode_responses=True)
        db0_sebelum = int(r_uts.dbsize())
        current_sebelum = r.get(config.KUNCI_VERSI)
        cetak(f"# Awal db0_DBSIZE={db0_sebelum} db{config.REDIS_DB_UAS}_DBSIZE={r.dbsize()} glc:current={current_sebelum!r}")

        spark = buat_spark(f"T6-muat-redis-{a.skenario}-v{a.versi}", delta=True)
        if not jalur_ada(spark, jalur_delta):
            cetak(f"[ GAGAL ] Tabel Delta tidak ditemukan di HDFS: {jalur_delta}")
            kode = 1
            return kode

        df_delta = siapkan_df_delta(spark, jalur_delta, a.versi)

        catatan_muat = []
        if not a.hanya_periksa:
            for ulangan in range(1, a.ulangan + 1):
                dihapus = hapus_kunci_versi(r, a.versi)
                cetak(f"# Ulangan {ulangan}/{a.ulangan}: UNLINK glc:v{a.versi}:* sebanyak {dihapus} kunci")

                mulai = time.perf_counter()
                baris, berkorban = tulis_dari_iterator(r, a.versi, (row.asDict() for row in df_delta.toLocalIterator()))
                if a.agregat:
                    tulis_agregat(spark, r, a.versi)
                detik = time.perf_counter() - mulai

                laju = baris / detik if detik > 0 else 0.0
                used_mem = int(r.info("memory")["used_memory"])
                waktu_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                cetak(
                    f"# Ulangan {ulangan}/{a.ulangan}: baris={baris} berkorban={berkorban} "
                    f"detik={detik:.3f} baris_per_detik={laju:.3f} used_memory={used_mem}"
                )
                catatan_muat.append({
                    "waktu_utc": waktu_utc,
                    "skenario": a.skenario,
                    "storage": "redis",
                    "versi_sumber": tahap,
                    "ulangan": ulangan,
                    "baris": baris,
                    "detik": detik,
                    "baris_per_detik": f"{laju:.3f}",
                    "catatan": a.catatan,
                })

        db0_sesudah = int(r_uts.dbsize())
        used_mem_akhir = periksa_batas_memori(r)
        dbsize_akhir = int(r.dbsize())
        cetak(f"# Akhir db{config.REDIS_DB_UAS}_DBSIZE={dbsize_akhir} used_memory={used_mem_akhir} byte")

        hasil = verifikasi_redis(
            spark,
            r,
            df_delta,
            a.skenario,
            a.versi,
            a.agregat,
            db0_sebelum,
            db0_sesudah,
            a.jadikan_aktif,
            current_sebelum,
        )
        lulus_inti = all(ok for _, ok, _ in hasil)

        if a.jadikan_aktif and not a.hanya_periksa:
            if lulus_inti:
                r.set(config.KUNCI_VERSI, str(a.versi))
                aktual_current = r.get(config.KUNCI_VERSI)
                hasil.append((
                    f"K7 glc:current bernilai {a.versi}",
                    aktual_current == str(a.versi),
                    f"terbaca={aktual_current!r}",
                ))
            else:
                hasil.append((
                    f"K7 glc:current bernilai {a.versi}",
                    False,
                    "tidak ditulis karena verifikasi data gagal",
                ))
        elif a.jadikan_aktif and a.hanya_periksa:
            aktual_current = r.get(config.KUNCI_VERSI)
            hasil.append((
                f"K7 glc:current bernilai {a.versi}",
                aktual_current == str(a.versi),
                f"terbaca={aktual_current!r}",
            ))

        lulus_data = all(ok for _, ok, _ in hasil)

        if a.catat and not a.hanya_periksa:
            if lulus_data:
                for item in catatan_muat:
                    catat.tambah_baris("load.csv", item)
                byte_csv = ukuran_berkas_hdfs(spark, jalur_csv) if jalur_ada(spark, jalur_csv) else 0
                rasio = f"{used_mem_akhir / byte_csv:.6f}" if byte_csv > 0 else ""
                catat.tambah_baris("ukuran.csv", {
                    "waktu_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "skenario": a.skenario,
                    "storage": "redis",
                    "tahap": tahap,
                    "byte_data": "",
                    "byte_log": "",
                    "byte_total": used_mem_akhir,
                    "jumlah_file": "",
                    "jumlah_kunci": dbsize_akhir,
                    "byte_csv_sumber": byte_csv,
                    "rasio_csv": rasio,
                })
            ok_k9, ket_k9 = periksa_ukuran_csv(config.RESULTS_DIR / "ukuran.csv", a.skenario, tahap)
            hasil.append(("K9 memori tercatat di results/ukuran.csv", ok_k9, ket_k9))

        for nama, ok, rincian in hasil:
            cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} v{a.versi} {nama}: {rincian}")
        if not a.agregat:
            cetak("# Info K5 dilewati karena --agregat tidak diberikan")
        if not a.catat or a.hanya_periksa:
            cetak("# Info K9 dilewati karena --catat tidak diberikan atau mode --hanya-periksa")

        kode = 0 if all(ok for _, ok, _ in hasil) else 1
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        if spark is not None:
            spark.stop()
        cetak(f"KESIMPULAN T6: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
