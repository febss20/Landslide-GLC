"""Benchmark Q4 (agregasi tahun dan kategori) serta bukti eksekusi paralel P02 (Performance Analyst).

Jalankan dari akar repositori di container spark:
    docker compose exec -T spark python benchmark/q4.py --skenario s1 --storage delta --versi v0 --cache hangat --catat --log docs/bukti/uas/Q4_v0_s1.log
    docker compose exec -T spark python benchmark/q4.py --skenario s1 --storage delta --versi v0 --cache dingin --ulangan-ke 1 --catat --log docs/bukti/uas/Q4_v0_s1.log
    docker compose exec -T spark python benchmark/q4.py --periksa results/q4.csv --versi-wajib v0 --log docs/bukti/uas/Q4_v0_periksa.log
    docker compose exec -T spark python benchmark/q4.py --skenario s4 --storage delta --versi v0 --bukti-p02 --log docs/bukti/uas/pemrosesan_spark.log

Query: groupBy(tahun, landslide_category).agg(count, sum(fatality_count)) pada semua baris skenario lalu collect().
"""
import argparse
from collections import defaultdict
from contextlib import redirect_stdout
import csv
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import shlex
import shutil
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmark import catat
from common import config
from common.kolom import FAKTOR_SKENARIO, JUMLAH_RECORD_DIHARAPKAN

# Angka acuan dari rencana implementasi Q4 dan Lampiran B.
JUMLAH_KELOMPOK_V0_ACUAN = 112
TOTAL_KORBAN_ASLI_ACUAN = 31061
STORAGE_Q4 = ("delta", "parquet")
VERSI_Q4 = ("v0", "v5")
CACHE_Q4 = ("hangat", "dingin")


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


def hitung_acuan_s1_csv(jalur_s1: Path, faktor: int = 1) -> dict[tuple[int, str | None], tuple[int, int | None]]:
    """Hitung agregat Q4 S1 v0 secara independen dengan modul csv (pola D13), lalu kalikan faktor."""
    jumlah: dict[tuple[int, str | None], int] = defaultdict(int)
    korban: dict[tuple[int, str | None], int] = defaultdict(int)
    punya_korban: set[tuple[int, str | None]] = set()
    with Path(jalur_s1).open(encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            tahun = int(r["tahun"])
            kat = r["landslide_category"] if r["landslide_category"] != "" else None
            kunci = (tahun, kat)
            jumlah[kunci] += 1
            if r["fatality_count"] != "":
                korban[kunci] += int(r["fatality_count"])
                punya_korban.add(kunci)
    return {
        k: (jumlah[k] * faktor, (korban[k] * faktor) if k in punya_korban else None)
        for k in jumlah
    }


def baris_ke_peta(rows) -> dict[tuple[int, str | None], tuple[int, int | None]]:
    peta = {}
    for r in rows:
        tahun = int(r["tahun"])
        kat = r["landslide_category"]
        jml = int(r["jumlah"])
        krb = None if r["korban"] is None else int(r["korban"])
        peta[(tahun, kat)] = (jml, krb)
    return peta


def bangun_df_q4(spark, storage: str, jalur: str):
    from pyspark.sql import functions as F
    df = spark.read.format("delta").load(jalur) if storage == "delta" else spark.read.parquet(jalur)
    return (
        df.groupBy("tahun", "landslide_category")
        .agg(F.count("*").alias("jumlah"), F.sum("fatality_count").alias("korban"))
    )


def jalankan_query_q4(spark, storage: str, jalur: str) -> tuple[list, float]:
    mulai = time.perf_counter()
    rows = bangun_df_q4(spark, storage, jalur).collect()
    ms = (time.perf_counter() - mulai) * 1000.0
    return rows, ms


def hitung_konkurensi_task(task_list: list[dict]) -> int:
    """Hitung jumlah maksimum task yang berjalan bersamaan dari rentang waktu launchTime sampai selesai."""
    peristiwa = []
    for t in task_list:
        mulai_str = t.get("launchTime")
        durasi = int(t.get("duration") or 0)
        if not mulai_str:
            continue
        ts = datetime.strptime(mulai_str, "%Y-%m-%dT%H:%M:%S.%fGMT").replace(tzinfo=timezone.utc)
        mulai_ms = int(ts.timestamp() * 1000)
        selesai_ms = mulai_ms + max(durasi, 1)
        peristiwa.append((mulai_ms, 1))
        peristiwa.append((selesai_ms, -1))
    peristiwa.sort(key=lambda x: (x[0], x[1]))
    aktif = 0
    maks = 0
    for _, delta in peristiwa:
        aktif += delta
        if aktif > maks:
            maks = aktif
    return maks


def ambil_json_spark_ui(url: str, timeout: float = 10.0):
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def kumpulkan_bukti_p02(spark, skenario: str, storage: str, versi: str, jalur: str, cetak) -> bool:
    """Simpan rencana fisik, konfigurasi efektif, dan bukti stage serta task Spark (P02, D33)."""
    from common.spark import jalur_ada

    if not jalur_ada(spark, jalur):
        cetak(f"[ GAGAL ] Jalur tabel tidak ditemukan: {jalur}")
        return False

    sc = spark.sparkContext
    df_input = spark.read.format("delta").load(jalur) if storage == "delta" else spark.read.parquet(jalur)
    partisi_input = df_input.rdd.getNumPartitions()
    df_agg = bangun_df_q4(spark, storage, jalur)

    buf = io.StringIO()
    with redirect_stdout(buf):
        df_agg.explain(mode="formatted")
    rencana_teks = buf.getvalue().strip()

    # Jalankan action nyata (bukan hanya explain) dan cocokkan dengan acuan independen.
    rows, ms = jalankan_query_q4(spark, storage, jalur)
    peta = baris_ke_peta(rows)
    total_baris = sum(v[0] for v in peta.values())
    total_korban = sum(v[1] for v in peta.values() if v[1] is not None)

    faktor = FAKTOR_SKENARIO[skenario]
    cocok_acuan = len(peta) == JUMLAH_KELOMPOK_V0_ACUAN and total_baris == JUMLAH_RECORD_DIHARAPKAN * faktor
    if versi == "v0":
        s1_csv = ROOT / "data" / "generated" / "s1.csv"
        if s1_csv.is_file():
            acuan = hitung_acuan_s1_csv(s1_csv, faktor=faktor)
            cocok_acuan = peta == acuan

    app_id = sc.applicationId
    ui_url = (sc.uiWebUrl or "http://127.0.0.1:4040").rstrip("/")
    # Di dalam container, alamat lokal UI selalu 127.0.0.1:4040.
    ui_base = "http://127.0.0.1:4040"
    jobs = ambil_json_spark_ui(f"{ui_base}/api/v1/applications/{app_id}/jobs")
    stages = ambil_json_spark_ui(f"{ui_base}/api/v1/applications/{app_id}/stages")
    detail_stages = []
    for st in stages:
        sid = st["stageId"]
        att = st["attemptId"]
        rinci = ambil_json_spark_ui(f"{ui_base}/api/v1/applications/{app_id}/stages/{sid}/{att}")
        detail_stages.append(rinci)

    dir_bukti = ROOT / "docs" / "bukti" / "uas" / "pemrosesan"
    dir_bukti.mkdir(parents=True, exist_ok=True)
    nama_dasar = f"q4_{skenario}_{storage}_{versi}"
    (dir_bukti / f"{nama_dasar}_jobs.json").write_text(json.dumps(jobs, indent=2), encoding="utf-8")
    (dir_bukti / f"{nama_dasar}_stages.json").write_text(json.dumps(detail_stages, indent=2), encoding="utf-8")
    (dir_bukti / f"{nama_dasar}_explain.txt").write_text(rencana_teks + "\n", encoding="utf-8")

    cetak(f"# P02 skenario={skenario} storage={storage} versi={versi} filter=semua_baris")
    cetak(f"# P02 master={sc.master} defaultParallelism={sc.defaultParallelism} partisi_input={partisi_input}")
    cetak(
        "# P02 konfigurasi "
        f"shuffle_partitions={spark.conf.get('spark.sql.shuffle.partitions')} "
        f"adaptive_enabled={spark.conf.get('spark.sql.adaptive.enabled')} "
        f"timeZone={spark.conf.get('spark.sql.session.timeZone')} "
        f"uiWebUrl={ui_url}"
    )
    cetak(f"# P02 hasil_action kelompok={len(peta)} total_baris={total_baris} total_korban={total_korban} durasi_ms={ms:.3f}")
    cetak("# P02 bukti_berkas " + f"docs/bukti/uas/pemrosesan/{nama_dasar}_explain.txt, _jobs.json, _stages.json")
    cetak("# P02 catatan testbed satu host dengan Spark lokal (local[*]), tidak menguji komputasi antarmesin")
    cetak("# P02 rencana_fisik_mulai")
    for line in rencana_teks.splitlines():
        cetak(line)
    cetak("# P02 rencana_fisik_selesai")

    maks_paralel_semua = 0
    total_task_selesai = 0
    for st in detail_stages:
        tasks_dict = st.get("tasks") or {}
        tasks_list = list(tasks_dict.values()) if isinstance(tasks_dict, dict) else tasks_dict
        konk = hitung_konkurensi_task(tasks_list)
        maks_paralel_semua = max(maks_paralel_semua, konk)
        n_complete = int(st.get("numCompleteTasks") or 0)
        total_task_selesai += n_complete
        cetak(
            f"# P02 stage id={st['stageId']} status={st.get('status')} "
            f"tasks_selesai={n_complete} maks_bersamaan={konk} "
            f"input_records={st.get('inputRecords', 0)} "
            f"shuffle_write_records={st.get('shuffleWriteRecords', 0)} "
            f"shuffle_read_records={st.get('shuffleReadRecords', 0)} "
            f"nama={st.get('name', '')}"
        )

    ok_stage = len(detail_stages) >= 2 and total_task_selesai >= 2
    ok_paralel = maks_paralel_semua >= 2
    cetak(f"[ {'LULUS' if cocok_acuan else 'GAGAL'} ] P02 hasil action cocok acuan independen: kelompok={len(peta)} baris={total_baris} korban={total_korban}")
    cetak(f"[ {'LULUS' if ok_stage else 'GAGAL'} ] P02 bukti stage dan task selesai: stages={len(detail_stages)} total_task_selesai={total_task_selesai}")
    cetak(f"[ {'LULUS' if ok_paralel else 'GAGAL'} ] P02 task berjalan bersamaan: maks_bersamaan={maks_paralel_semua}")
    return cocok_acuan and ok_stage and ok_paralel


def periksa_q4_csv(jalur: Path, versi_wajib: str = "v0") -> list[tuple[str, bool, str]]:
    """Periksa kelengkapan dan konsistensi results/q4.csv (K4, C46)."""
    p = Path(jalur)
    if not p.is_file():
        return [("K4 kelengkapan q4.csv", False, f"berkas tidak ada: {p}")]

    with p.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        rows = list(reader)

    kolom_wajib = catat.KOLOM_RESULTS["q4.csv"]
    if header != kolom_wajib or not rows:
        return [("K4 kelengkapan q4.csv", False, f"header_cocok={header == kolom_wajib} baris={len(rows)}")]

    daftar_versi = ("v0",) if versi_wajib == "v0" else VERSI_Q4
    hitungan: dict[tuple[str, str, str, str], int] = defaultdict(int)
    ms_buruk = []
    kelompok_buruk = []
    for idx, r in enumerate(rows, 2):
        k = (r["skenario"], r["storage"], r["versi"], r["cache"])
        hitungan[k] += 1
        if float(r["ms"]) <= 0:
            ms_buruk.append(idx)
        if r["versi"] == "v0" and int(r["baris_hasil"]) != JUMLAH_KELOMPOK_V0_ACUAN:
            kelompok_buruk.append((idx, r["baris_hasil"]))

    kurang = []
    target_total = 0
    for s in FAKTOR_SKENARIO:
        for st in STORAGE_Q4:
            for v in daftar_versi:
                for c, n_wajib in (("hangat", 10), ("dingin", 3)):
                    target_total += n_wajib
                    got = hitungan[(s, st, v, c)]
                    if got != n_wajib:
                        kurang.append(f"{s}/{st}/{v}/{c}={got} (harus {n_wajib})")

    ok_lengkap = len(kurang) == 0 and len(rows) == target_total
    return [
        ("K4 kelengkapan q4.csv", ok_lengkap, f"baris={len(rows)} target={target_total} selisih={kurang[:5]}"),
        ("K4 nilai ms positif", len(ms_buruk) == 0, f"salah={len(ms_buruk)}"),
        ("K1 jumlah kelompok v0 112", len(kelompok_buruk) == 0, f"salah={len(kelompok_buruk)} contoh={kelompok_buruk[:5]}"),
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


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Benchmark Q4 (agregasi tahun dan kategori) pada Delta dan Parquet.")
    p.add_argument("--skenario", choices=list(FAKTOR_SKENARIO))
    p.add_argument("--storage", choices=list(STORAGE_Q4))
    p.add_argument("--versi", choices=list(VERSI_Q4))
    p.add_argument("--cache", choices=list(CACHE_Q4))
    p.add_argument("--ulangan", type=int, help="Jumlah ulangan hangat (bawaan 10) atau dingin (bawaan 1)")
    p.add_argument("--ulangan-ke", type=int, default=1, help="Nomor ulangan untuk mode --cache dingin (1 sampai 3)")
    p.add_argument("--catat", action="store_true", help="Tulis hasil pengukuran ke results/q4.csv")
    p.add_argument("--tujuan", help="Bagian jalur relatif tabel di bawah skenario (untuk uji gagal)")
    p.add_argument("--bukti-p02", action="store_true", help="Ambil bukti eksekusi paralel P02 terpisah dari benchmark")
    p.add_argument("--periksa", type=Path, help="Periksa berkas results/q4.csv terhadap kelengkapan Q4")
    p.add_argument("--versi-wajib", choices=["v0", "semua"], default="v0", help="Cakupan versi untuk --periksa")
    p.add_argument("--log", type=Path, help="Salin keluaran ke berkas log (tidak boleh di results/)")
    a = p.parse_args(argv)

    if not a.periksa and not a.bukti_p02 and not (a.skenario and a.storage and a.versi and a.cache):
        p.error("Wajib memberikan --skenario, --storage, --versi, dan --cache, atau --bukti-p02, atau --periksa")
    if a.bukti_p02 and not (a.skenario and a.storage and a.versi):
        p.error("--bukti-p02 memerlukan --skenario, --storage, dan --versi")
    if a.bukti_p02 and a.catat:
        p.error("--bukti-p02 tidak boleh digabung dengan --catat (terpisah dari interval pengukuran)")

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
        cetak("# Perintah python benchmark/q4.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for key in ("UAS_ROOT", "AGREGAT_ROOT", "REDIS_DB_UAS"):
            cetak(f"# {key}={getattr(config, key)}")
        for name in ("benchmark/q4.py", "common/config.py", "common/spark.py", "benchmark/catat.py"):
            cetak(f"# SHA256 kode {name} {sha256_berkas(ROOT / name)}")

        if a.periksa:
            hasil = periksa_q4_csv(a.periksa, versi_wajib=a.versi_wajib)
            for nama, ok, rincian in hasil:
                cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {rincian}")
            kode = 0 if all(ok for _, ok, _ in hasil) else 1
            return kode

        try:
            validasi_uas_root(config.UAS_ROOT)
        except ValueError as e:
            cetak(f"[ GAGAL ] {e}")
            kode = 2
            return kode

        from common.spark import buat_spark, jalur_ada

        jalur_tabel = config.jalur_skenario(a.skenario, a.tujuan) if a.tujuan else config.jalur_skenario(a.skenario, a.storage)
        storage_pembanding = "parquet" if a.storage == "delta" else "delta"
        jalur_pembanding = config.jalur_skenario(a.skenario, storage_pembanding)
        cetak(f"# Target {jalur_tabel}")

        spark = buat_spark(f"Q4-{a.storage}-{a.skenario}-{a.versi}", delta=True)

        if a.bukti_p02:
            ok_p02 = kumpulkan_bukti_p02(spark, a.skenario, a.storage, a.versi, jalur_tabel, cetak)
            kode = 0 if ok_p02 else 1
            return kode

        if not jalur_ada(spark, jalur_tabel):
            cetak(f"[ GAGAL ] Tabel tidak ditemukan di HDFS: {jalur_tabel}")
            kode = 1
            return kode

        catatan_baris = []
        rows_terakhir = None

        if a.cache == "hangat":
            rows_warm, ms_warm = jalankan_query_q4(spark, a.storage, jalur_tabel)
            cetak(f"# Pemanasan: ms={ms_warm:.3f} baris_hasil={len(rows_warm)}")
            n_ulang = a.ulangan if a.ulangan is not None else 10
            for i in range(1, n_ulang + 1):
                rows_terakhir, ms = jalankan_query_q4(spark, a.storage, jalur_tabel)
                waktu_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                cetak(f"# Hangat {i}/{n_ulang}: ms={ms:.3f} baris_hasil={len(rows_terakhir)}")
                catatan_baris.append({
                    "waktu_utc": waktu_utc,
                    "skenario": a.skenario,
                    "storage": a.storage,
                    "versi": a.versi,
                    "cache": "hangat",
                    "ulangan": i,
                    "ms": ms,
                    "baris_hasil": len(rows_terakhir),
                })
        else:
            rows_terakhir, ms = jalankan_query_q4(spark, a.storage, jalur_tabel)
            waktu_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            cetak(f"# Dingin ulangan_ke={a.ulangan_ke}: ms={ms:.3f} baris_hasil={len(rows_terakhir)}")
            catatan_baris.append({
                "waktu_utc": waktu_utc,
                "skenario": a.skenario,
                "storage": a.storage,
                "versi": a.versi,
                "cache": "dingin",
                "ulangan": a.ulangan_ke,
                "ms": ms,
                "baris_hasil": len(rows_terakhir),
            })

        # Pemeriksaan kebenaran hasil di luar interval pengukuran.
        peta_hasil = baris_ke_peta(rows_terakhir)
        faktor = FAKTOR_SKENARIO[a.skenario]
        hasil = []

        if a.versi == "v0":
            hasil.append((
                "K1 jumlah kelompok v0",
                len(peta_hasil) == JUMLAH_KELOMPOK_V0_ACUAN,
                f"terbaca={len(peta_hasil)} target={JUMLAH_KELOMPOK_V0_ACUAN}",
            ))
            s1_csv = ROOT / "data" / "generated" / "s1.csv"
            if s1_csv.is_file():
                acuan = hitung_acuan_s1_csv(s1_csv, faktor=faktor)
                cocok_k2 = peta_hasil == acuan
                selisih_kunci = len(set(peta_hasil) ^ set(acuan))
                selisih_nilai = sum(1 for k in set(peta_hasil) & set(acuan) if peta_hasil[k] != acuan[k])
                hasil.append((
                    "K2 isi v0 sama dengan f kali S1",
                    cocok_k2,
                    f"selisih_kunci={selisih_kunci} selisih_nilai={selisih_nilai} faktor={faktor}",
                ))
            else:
                total_b = sum(v[0] for v in peta_hasil.values())
                total_k = sum(v[1] for v in peta_hasil.values() if v[1] is not None)
                hasil.append((
                    "K2 total baris dan korban v0",
                    total_b == JUMLAH_RECORD_DIHARAPKAN * faktor and total_k == TOTAL_KORBAN_ASLI_ACUAN * faktor,
                    f"baris={total_b} korban={total_k}",
                ))
        else:
            total_b = sum(v[0] for v in peta_hasil.values())
            hasil.append((
                "K1 total baris v5",
                total_b == JUMLAH_RECORD_DIHARAPKAN * faktor,
                f"kelompok={len(peta_hasil)} total_baris={total_b}",
            ))

        if jalur_ada(spark, jalur_pembanding):
            rows_banding, _ = jalankan_query_q4(spark, storage_pembanding, jalur_pembanding)
            peta_banding = baris_ke_peta(rows_banding)
            hasil.append((
                f"K3 {a.storage} sama dengan {storage_pembanding}",
                peta_hasil == peta_banding,
                f"kelompok_{a.storage}={len(peta_hasil)} kelompok_{storage_pembanding}={len(peta_banding)}",
            ))
        else:
            hasil.append((f"K3 pembanding {storage_pembanding} ada", False, f"tidak ditemukan: {jalur_pembanding}"))

        lulus = all(ok for _, ok, _ in hasil)
        if a.catat and lulus:
            for item in catatan_baris:
                catat.tambah_baris("q4.csv", item)
            cetak(f"# Tercatat {len(catatan_baris)} baris di results/q4.csv")

        for nama, ok, rincian in hasil:
            cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {a.skenario} {a.storage} {a.versi} {a.cache} {nama}: {rincian}")
        kode = 0 if lulus else 1
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        if spark is not None:
            spark.stop()
        cetak(f"KESIMPULAN Q4: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
