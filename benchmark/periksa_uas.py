"""Pemeriksa otomatis UAS (Kartu V): C01 sampai C99 dan DOC01 sampai DOC06 (D33).

Contoh pemakaian:
    python benchmark/periksa_uas.py                     # pemeriksaan berkas di repositori, tanpa Docker
    python benchmark/periksa_uas.py --minggu 1          # pemeriksaan definisi selesai minggu 1
    python benchmark/periksa_uas.py --minggu 2          # pemeriksaan inti lengkap (C01 sampai C76, C90, C91, C98, C99)
    python benchmark/periksa_uas.py --cek C01 C44 C90   # pemeriksaan tertentu (termasuk DOC01 sampai DOC06)
    python benchmark/periksa_uas.py --data              # ikut memeriksa data Docker/HDFS/Redis
    python benchmark/periksa_uas.py --paket             # pemeriksaan dokumentasi D33 (DOC01 sampai DOC06)
    python benchmark/periksa_uas.py --ketat             # wajib lulus implementasi inti (C99 ketat) dan paket DOC01..DOC06

Pemeriksaan berkas berjalan di host dengan pustaka standar Python.
Status implementasi dan status paket dokumentasi selalu dicetak terpisah (D33).
"""
import argparse
import ast
from collections import defaultdict
import csv
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmark import catat, docker_stats, nilai_hipotesis, q1_q3, q4, ringkas, ukuran
from common import config, kolom

# Acuan independen dari rencana implementasi bagian 2.1 dan Lampiran B.
URUTAN_KOLOM_ACUAN = (
    "event_id event_date tahun bulan event_title event_description "
    "landslide_category landslide_trigger landslide_size landslide_setting "
    "fatality_count injury_count country_name country_code admin_division_name "
    "location_accuracy latitude longitude storm_name source_name "
    "event_import_source is_synthetic source_event_id"
).split()

JUMLAH_BARIS_S1 = 11033
TOTAL_KORBAN_S1_V0 = 31061
KORBAN_KOSONG_S1_V0 = 1385
NEGARA_KOSONG_S1_V0 = 1562
KUBUS_V0_ACUAN = 4341
AKURASI_V0_ACUAN = 569
B2_SUMBER_ACUAN = {
    2007: 230, 2008: 300, 2009: 235, 2010: 605, 2011: 540,
    2012: 316, 2013: 462, 2014: 524, 2015: 636, 2016: 668, 2017: 700,
}
A4_GLOBAL_V0_ACUAN = [
    (4924, 5000), (6009, 2100), (2218, 1765), (1078, 491), (4652, 430),
    (2989, 424), (1538, 388), (2990, 378), (10790, 329), (10029, 312),
]
A3_TOP5_V0 = [("US", 2992), ("IN", 1265), ("PH", 675), ("NP", 481), ("CN", 426)]
A3_TOP5_V5 = [("US", 3605), ("IN", 1500), ("PH", 728), ("NP", 548), ("CN", 458)]
A5_V0_ACUAN = {
    "downpour": 4680, "rain": 2592, "unknown": 1691,
    "continuous_rain": 748, "tropical_cyclone": 561, "kosong": 23,
}
B3_ACUAN = {
    "baris_berubah": (0, 3056, 3056),
    "exact": (1386, 1484, 98),
    "korban": (31061, 31551, 490),
    "negara_kosong": (1562, 54, -1508),
    "pemicu_unknown": (1691, 2482, 791),
    "test": (90, 0, -90),
}
TARGET_KOREKSI_T4A = {
    "s1": {"r1": 1508, "r2": 90, "r3": 110, "r4": 552, "r5": 1103},
    "s2": {"r1": 15080, "r2": 900, "r3": 1103, "r4": 5517, "r5": 11033},
    "s3": {"r1": 75400, "r2": 4500, "r3": 5517, "r4": 27583, "r5": 55165},
    "s4": {"r1": 150800, "r2": 9000, "r3": 11033, "r4": 55165, "r5": 110330},
}
PERINTAH_TULIS_REDIS = frozenset({
    "set", "hset", "hmset", "mset", "setex", "psetex", "setnx",
    "zadd", "zrem", "zincrby", "delete", "unlink", "flushdb", "flushall",
    "hdel", "hincrby", "sadd", "srem", "lpush", "rpush", "expire", "pexpire", "rename",
})
BERKAS_RESULTS_SAH = frozenset({
    ".gitkeep",
    "load.csv", "q1_q3.csv", "q4.csv", "q5.csv", "q6.csv",
    "ukuran.csv", "ringkasan.csv", "hipotesis.md",
    "pemulihan.csv", "konkurensi.csv", "gagal_tulis.md",
})
KODE_ANALITIK = ("a1", "a2", "a3", "a4", "a5", "b1", "b2", "b3", "b4")
KODE_ANALITIK_CSV = ("a1", "a2", "a3", "a4", "a5", "b1", "b2", "b3", "b4", "kubus", "akurasi")

# Pemetaan kesegaran C99: log utama terhadap skrip penghasilnya.
PETA_KESEGARAN_UAS = (
    ("docs/bukti/uas/T1_s1.log", ("scripts/bersihkan.py", "common/baca_csv.py")),
    ("docs/bukti/uas/T2_s4.log", ("scripts/data/generate.py",)),
    ("docs/bukti/uas/T3a_semua.log", ("scripts/salin_skenario_ke_hdfs.py",)),
    ("docs/bukti/uas/T3b_s4.log", ("delta/muat_skenario.py",)),
    ("docs/bukti/uas/T3c_s4.log", ("parquet/muat_skenario.py",)),
    ("docs/bukti/uas/T4a_dokumen.log", ("scripts/data/revisi.py",)),
    ("docs/bukti/uas/T4b_s4.log", ("delta/revisi.py",)),
    ("docs/bukti/uas/Q5_terkumpul_parquet_s4.log", ("parquet/revisi.py",)),
    ("docs/bukti/uas/Q6_salin_s4.log", ("parquet/salin_versi.py",)),
    ("docs/bukti/uas/Q6_periksa.log", ("delta/time_travel.py", "parquet/time_travel.py")),
    ("docs/bukti/uas/T5_cek_semua.log", ("analitik/agregat.py", "analitik/cek_agregat.py")),
    ("docs/bukti/uas/T6_s1_v5_dashboard.log", ("redis/muat_uas.py",)),
    ("docs/bukti/uas/Q4_periksa_semua.log", ("benchmark/q4.py",)),
    ("docs/bukti/uas/Q13_periksa.log", ("benchmark/q1_q3.py",)),
    ("docs/bukti/uas/U1_akhir_periksa.log", ("benchmark/ukuran.py",)),
    ("docs/bukti/uas/H_ringkas.log", ("benchmark/ringkas.py",)),
    ("docs/bukti/uas/H_hipotesis.log", ("benchmark/nilai_hipotesis.py",)),
    ("docs/bukti/uas/D2_D5_dashboard.log", (
        "dashboard/app.py", "dashboard/data.py",
        "dashboard/halaman/ringkasan.py", "dashboard/halaman/negara.py",
        "dashboard/halaman/pola.py", "dashboard/halaman/pelaporan.py",
        "dashboard/halaman/versi.py",
    )),
)

SEMUA_CEK_BERKAS = (
    "C01", "C03", "C10", "C11", "C12", "C24", "C33",
    "C40", "C41", "C42", "C43", "C44", "C45", "C46", "C47",
    "C50", "C53", "C54", "C55", "C56", "C57", "C58", "C59",
    "C71", "C80", "C81", "C82", "C90", "C91", "C98", "C99",
)
SEMUA_CEK_DATA = (
    "C02", "C13", "C20", "C21", "C22", "C23",
    "C30", "C31", "C32", "C34", "C35", "C36", "C37",
    "C51", "C52", "C60", "C61", "C62",
    "C70", "C72", "C73", "C74", "C75", "C76",
)
SEMUA_CEK_DOC = ("DOC01", "DOC02", "DOC03", "DOC04", "DOC05", "DOC06")
SEMUA_CEK_SAH = tuple(sorted(set(SEMUA_CEK_BERKAS) | set(SEMUA_CEK_DATA) | set(SEMUA_CEK_DOC)))


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


def _baca_teks(jalur: Path) -> str:
    return jalur.read_text(encoding="utf-8", errors="replace")


def _baca_csv(jalur: Path) -> list[dict[str, str]]:
    with jalur.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def _jalankan_cmd(cmd: list[str], cwd: Path, timeout: int = 120) -> tuple[int, str]:
    try:
        r = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
        return r.returncode, (r.stdout or "") + (r.stderr or "")
    except (OSError, subprocess.TimeoutExpired) as e:
        return 127, str(e)


def _cek_log_lulus(root: Path, rel_log: str, kata_wajib: tuple[str, ...] = ("LULUS",)) -> tuple[bool, str]:
    p = root / rel_log
    if not p.is_file():
        return False, f"log tidak ditemukan: {rel_log}"
    teks = _baca_teks(p)
    kurang = [k for k in kata_wajib if k not in teks]
    ada_gagal = "[ GAGAL ]" in teks or ": GAGAL" in teks
    ok = not kurang and not ada_gagal
    return ok, f"berkas={rel_log} kurang={kurang} ada_gagal={ada_gagal}"


# ------------------------------------------------------------------ C01..C03 (T0)

def periksa_c01(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    db = int(os.getenv("REDIS_DB_UAS", "1"))
    return [
        ("C01 urutan kolom", kolom.KOLOM_BERSIH == URUTAN_KOLOM_ACUAN, str(kolom.KOLOM_BERSIH)),
        ("C01 jumlah kolom", kolom.JUMLAH_KOLOM_BERSIH == len(kolom.KOLOM_BERSIH) == 23, str(len(kolom.KOLOM_BERSIH))),
        ("C01 faktor", kolom.FAKTOR_SKENARIO == {"s1": 1, "s2": 10, "s3": 50, "s4": 100}, str(kolom.FAKTOR_SKENARIO)),
        ("C01 database efektif", config.REDIS_DB_UAS == db and db > 0, str(config.REDIS_DB_UAS)),
    ]


def periksa_c02(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    if not mode_data:
        ok, ket = _cek_log_lulus(root, "docs/bukti/uas/T0_lingkungan.log", ("LULUS",))
        if not ok:
            # Alternatif bukti dari M1 yang memeriksa Memory limit 4 container inti.
            p_dc = root / "docker-compose.yml"
            teks = _baca_teks(p_dc) if p_dc.is_file() else ""
            ok_dc = "&batas" in teks and "*batas" in teks and "mem_limit" in teks and "cpus" in teks
            return [("C02 batas sumber daya docker-compose", ok_dc, "menggunakan anchor *batas seragam")]
        return [("C02 batas sumber daya dari log T0", ok, ket)]

    nama_layanan = ("namenode", "datanode", "redis", "spark", "dashboard")
    rc, out = _jalankan_cmd(["docker", "compose", "--profile", "dashboard", "ps", "-aq"], root)
    if rc != 0 or not out.strip():
        return [("C02 docker inspect lima container", False, f"gagal membaca container: {out.strip()}")]
    ids = [x.strip() for x in out.splitlines() if x.strip()]
    rc2, out2 = _jalankan_cmd(["docker", "inspect", *ids], root)
    if rc2 != 0:
        return [("C02 docker inspect lima container", False, out2.strip())]
    info = json.loads(out2)
    mem_set = set()
    cpu_set = set()
    ditemukan = []
    for item in info:
        srv = item.get("Config", {}).get("Labels", {}).get("com.docker.compose.service", "")
        if srv in nama_layanan:
            ditemukan.append(srv)
            hc = item.get("HostConfig", {})
            mem_set.add(int(hc.get("Memory", 0)))
            cpu_set.add(int(hc.get("NanoCpus", 0)))
    ok = len(set(ditemukan)) == 5 and len(mem_set) == 1 and len(cpu_set) == 1 and 0 not in mem_set and 0 not in cpu_set
    return [("C02 batas Memory dan NanoCpus lima container sama", ok, f"layanan={sorted(set(ditemukan))} mem={mem_set} cpu={cpu_set}")]


def periksa_c03(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p_mesin = root / "docs" / "mesin.md"
    p_kep = root / "docs" / "keputusan.md"
    hasil = []
    if not p_mesin.is_file():
        hasil.append(("C03 docs/mesin.md lengkap", False, "berkas tidak ada"))
    else:
        t = _baca_teks(p_mesin).lower()
        butir = ("cpu", "ram", "disk", "windows", "docker", "vm")
        kurang = [b for b in butir if b not in t]
        hasil.append(("C03 docs/mesin.md lengkap", len(kurang) == 0, f"kurang={kurang}"))
    if not p_kep.is_file():
        hasil.append(("C03 keputusan pengesahan U1 sampai U15", False, "docs/keputusan.md tidak ada"))
    else:
        t = _baca_teks(p_kep)
        ok = "D30" in t and "U1" in t and "U15" in t
        hasil.append(("C03 keputusan pengesahan U1 sampai U15", ok, f"D30_U1_U15={ok}"))
    return hasil


# ------------------------------------------------------------------ C10..C13 (T1, T2, T3a)

def periksa_c10(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p = root / "data" / "generated" / "s1.csv"
    if not p.is_file():
        return [("C10 data/generated/s1.csv ada", False, f"tidak ditemukan: {p}")]
    n = 0
    korban = 0
    korban_kosong = 0
    negara_kosong = 0
    ids = set()
    bukan_asli = 0
    with p.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        if header != URUTAN_KOLOM_ACUAN:
            return [("C10 header s1.csv 23 kolom", False, f"header tidak cocok ({len(header or [])} kolom)")]
        for r in reader:
            n += 1
            ids.add(r["event_id"])
            if r["is_synthetic"].lower() != "false":
                bukan_asli += 1
            if r["fatality_count"] == "":
                korban_kosong += 1
            else:
                korban += int(r["fatality_count"])
            if r["country_code"] == "":
                negara_kosong += 1
    ok = (
        n == JUMLAH_BARIS_S1
        and len(ids) == JUMLAH_BARIS_S1
        and bukan_asli == 0
        and korban == TOTAL_KORBAN_S1_V0
        and korban_kosong == KORBAN_KOSONG_S1_V0
        and negara_kosong == NEGARA_KOSONG_S1_V0
    )
    return [(
        "C10 isi data/generated/s1.csv sesuai T1",
        ok,
        f"baris={n} unik={len(ids)} korban={korban} kosong={korban_kosong} negara_kosong={negara_kosong}",
    )]


def periksa_c11(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p_s1 = root / "data" / "generated" / "s1.csv"
    p_raw = root / "data" / "raw" / "Global_Landslide_Catalog_Export_rows.csv"
    if not p_s1.is_file() or not p_raw.is_file():
        return [("C11 berkas s1.csv dan raw CSV tersedia", False, f"s1={p_s1.is_file()} raw={p_raw.is_file()}")]
    kolom_teks = ("event_title", "event_description", "country_name", "source_name")
    raw_map = {}
    multiline_raw = 0
    with p_raw.open(encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            eid = r["event_id"]
            raw_map[eid] = tuple(r[k] for k in kolom_teks)
            if any("\n" in r[k] or "\r" in r[k] for k in kolom_teks):
                multiline_raw += 1
    beda = 0
    multiline_s1 = 0
    with p_s1.open(encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            eid = r["event_id"]
            val = tuple(r[k] for k in kolom_teks)
            if raw_map.get(eid) != val:
                beda += 1
            if any("\n" in x or "\r" in x for x in val):
                multiline_s1 += 1
    ok = beda == 0 and multiline_s1 == multiline_raw and multiline_s1 >= 7
    return [(
        "C11 teks s1.csv sama dengan raw CSV termasuk multiline",
        ok,
        f"beda={beda} multiline_s1={multiline_s1} multiline_raw={multiline_raw}",
    )]


def periksa_c12(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    masalah = []
    for sk, f_sk in (("s2", 10), ("s3", 50), ("s4", 100)):
        p = root / "data" / "generated" / f"{sk}.csv"
        if not p.is_file():
            masalah.append(f"{sk}.csv hilang")
            continue
        n = 0
        asli = 0
        with p.open(encoding="utf-8", newline="") as f:
            reader = csv.reader(f)
            header = next(reader, None)
            if header != URUTAN_KOLOM_ACUAN:
                masalah.append(f"{sk} header salah")
                continue
            idx_syn = header.index("is_synthetic")
            for row in reader:
                n += 1
                if row[idx_syn].lower() == "false":
                    asli += 1
        target = JUMLAH_BARIS_S1 * f_sk
        if n != target or asli != JUMLAH_BARIS_S1:
            masalah.append(f"{sk}: baris={n}/{target} asli={asli}/{JUMLAH_BARIS_S1}")
    return [("C12 CSV skenario S2 sampai S4 sesuai T2", len(masalah) == 0, "semua cocok" if not masalah else str(masalah))]


def _uri_hdfs_host_atau_docker(uri: str) -> list[str]:
    if "namenode" in uri:
        return [uri, uri.replace("namenode", "127.0.0.1")]
    return [uri]


def periksa_c13(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    ok_log, ket_log = _cek_log_lulus(root, "docs/bukti/uas/T3a_semua.log", ("KESIMPULAN T3a: LULUS",))
    hasil = [("C13 bukti penyalinan HDFS T3a_semua.log", ok_log, ket_log)]
    if mode_data:
        salah = []
        for sk in ("s1", "s2", "s3", "s4"):
            p_lokal = root / "data" / "generated" / f"{sk}.csv"
            uri = config.jalur_skenario(sk, "csv/data.csv")
            uk_hdfs = None
            err_akhir = None
            for kandidat in _uri_hdfs_host_atau_docker(uri):
                try:
                    uk_hdfs = ukuran.ukuran_csv_webhdfs(kandidat)
                    break
                except Exception as e:
                    err_akhir = e
            if uk_hdfs is None:
                salah.append(f"{sk}: {err_akhir}")
            elif not p_lokal.is_file() or uk_hdfs != p_lokal.stat().st_size:
                salah.append(f"{sk}: hdfs={uk_hdfs} lokal={p_lokal.stat().st_size if p_lokal.is_file() else -1}")
        hasil.append(("C13 ukuran CSV HDFS sama dengan lokal", len(salah) == 0, str(salah)))
    return hasil


# ------------------------------------------------------------------ C20..C24 (T3b, T3c)

def periksa_c20(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    hasil = []
    for sk in ("s1", "s2", "s3", "s4"):
        ok, ket = _cek_log_lulus(root, f"docs/bukti/uas/T3b_{sk}.log", ("KESIMPULAN T3b: LULUS",))
        hasil.append((f"C20 Delta v0 {sk} (log T3b)", ok, ket))
    return hasil


def periksa_c21(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    hasil = []
    for sk in ("s1", "s2", "s3", "s4"):
        ok, ket = _cek_log_lulus(root, f"docs/bukti/uas/T3b_{sk}.log", ("tabel_minus_csv=0 csv_minus_tabel=0", "KESIMPULAN T3b: LULUS"))
        hasil.append((f"C21 Delta v0 {sk} exceptAll CSV sumber", ok, ket))
    return hasil


def periksa_c22(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    if mode_data:
        uri = f"{config.HDFS_URI.rstrip('/')}/{config.UAS_ROOT.lstrip('/')}"
        err_akhir = None
        for kandidat in _uri_hdfs_host_atau_docker(uri):
            try:
                ok, ket = ukuran.periksa_replikasi_hdfs(kandidat)
                return [("C22 hdfs fsck UAS_ROOT sehat tanpa under-replicated", ok, ket)]
            except Exception as e:
                err_akhir = e
        return [("C22 hdfs fsck UAS_ROOT sehat tanpa under-replicated", False, str(err_akhir))]
    ok, ket = _cek_log_lulus(root, "docs/bukti/uas/T3b_s4.log", ("under_replicated=0 missing=0 corrupt=0", "KESIMPULAN T3b: LULUS"))
    return [("C22 hdfs fsck (dari bukti T3b_s4.log)", ok, ket)]


def periksa_c23(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    hasil = []
    for sk in ("s1", "s2", "s3", "s4"):
        ok, ket = _cek_log_lulus(root, f"docs/bukti/uas/T3c_{sk}.log", ("KESIMPULAN T3c: LULUS",))
        hasil.append((f"C23 Parquet v0 {sk} (log T3c)", ok, ket))
    return hasil


def _cek_baca_csv_bersih_ast(jalur: Path) -> tuple[bool, str]:
    if not jalur.is_file():
        return False, f"berkas tidak ada: {jalur}"
    pohon = ast.parse(_baca_teks(jalur), filename=str(jalur))
    pakai_bersih = False
    pakai_raw_csv = False
    for node in ast.walk(pohon):
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id == "baca_csv_bersih":
                pakai_bersih = True
            elif isinstance(node.func, ast.Attribute):
                if node.func.attr == "baca_csv_bersih":
                    pakai_bersih = True
                elif node.func.attr == "csv":
                    pakai_raw_csv = True
    return pakai_bersih and not pakai_raw_csv, f"baca_csv_bersih={pakai_bersih} spark_csv_langsung={pakai_raw_csv}"


def periksa_c24(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    hasil = []
    for rel in ("delta/muat_skenario.py", "parquet/muat_skenario.py"):
        ok, ket = _cek_baca_csv_bersih_ast(root / rel)
        hasil.append((f"C24 {rel} memakai common/baca_csv.py", ok, ket))
    for sk in ("s1", "s2", "s3", "s4"):
        ok, ket = _cek_log_lulus(root, f"docs/bukti/uas/T3c_{sk}.log", ("Delta", "KESIMPULAN T3c: LULUS"))
        hasil.append((f"C24 Parquet v0 {sk} sama dengan Delta v0", ok, ket))
    return hasil


# ------------------------------------------------------------------ C30..C37 (T4a, T4b, T4c)

def periksa_c30(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    hasil = []
    for sk in ("s1", "s2", "s3", "s4"):
        ok, ket = _cek_log_lulus(root, f"docs/bukti/uas/T4a_{sk}.log", ("KESIMPULAN T4a: LULUS",))
        hasil.append((f"C30 jumlah baris koreksi T4a {sk}", ok, ket))
    return hasil


def periksa_c31(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    ok, ket = _cek_log_lulus(root, "docs/bukti/uas/T4a_s1.log", ("K6", "K7", "K8", "K9", "K11", "KESIMPULAN T4a: LULUS"))
    return [("C31 R1 S1, ubah nilai, unik, deterministik", ok, ket)]


def periksa_c32(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    hasil = []
    for sk in ("s1", "s2", "s3", "s4"):
        ok, ket = _cek_log_lulus(root, f"docs/bukti/uas/T4a_{sk}_terkumpul.log", ("2010", "KESIMPULAN T4a: LULUS"))
        hasil.append((f"C32 varian terkumpul {sk} hanya tahun 2010", ok, ket))
    return hasil


def periksa_c33(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p = root / "docs" / "hasil-revisi.md"
    if not p.is_file():
        return [("C33 docs/hasil-revisi.md cocok C30", False, "berkas tidak ada")]
    teks = _baca_teks(p)
    kurang = []
    for sk, peta in TARGET_KOREKSI_T4A.items():
        for put, angka in peta.items():
            # Cari angka baik polos maupun berformat titik ribuan.
            fmt = f"{angka:,}".replace(",", ".")
            if str(angka) not in teks and fmt not in teks:
                kurang.append(f"{sk}/{put}={angka}")
    return [("C33 docs/hasil-revisi.md memuat seluruh 20 angka C30", len(kurang) == 0, f"kurang={kurang[:5]}")]


def periksa_c34(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    hasil = []
    for sk in ("s1", "s2", "s3", "s4"):
        ok, ket = _cek_log_lulus(root, f"docs/bukti/uas/T4b_{sk}.log", ("KESIMPULAN T4b: LULUS",))
        hasil.append((f"C34 riwayat Delta v0..v5 tanpa VACUUM {sk}", ok, ket))
    return hasil


def periksa_c35(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    hasil = []
    for sk in ("s1", "s2", "s3", "s4"):
        ok, ket = _cek_log_lulus(root, f"docs/bukti/uas/T4b_{sk}.log", ("v0", "KESIMPULAN T4b: LULUS"))
        hasil.append((f"C35 isi Delta v5 dan v0 tetap terbaca {sk}", ok, ket))
    return hasil


def periksa_c36(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    hasil = []
    for sk in ("s1", "s2", "s3", "s4"):
        ok, ket = _cek_log_lulus(root, f"docs/bukti/uas/T4c_{sk}.log", ("KESIMPULAN T4c: LULUS",))
        hasil.append((f"C36 Parquet setara Delta v5 dan bersih {sk}", ok, ket))
    return hasil


def periksa_c37(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    hasil = []
    for sk in ("s1", "s2", "s3", "s4"):
        ok, ket = _cek_log_lulus(root, f"docs/bukti/uas/Q5_terkumpul_parquet_{sk}.log", ("KESIMPULAN T4c: LULUS",))
        hasil.append((f"C37 partisi Parquet tidak terkena tetap mtime {sk}", ok, ket))
    return hasil


# ------------------------------------------------------------------ C40..C47 (Benchmark inti)

def periksa_c40(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p = root / "results" / "load.csv"
    if not p.is_file():
        return [("C40 results/load.csv lengkap dan konsisten", False, f"berkas tidak ada: {p}")]
    with p.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        rows = list(reader)
    if header != catat.KOLOM_RESULTS["load.csv"]:
        return [("C40 header results/load.csv", False, f"header salah: {header}")]
    hitung: dict[tuple[str, str, str], set[int]] = defaultdict(set)
    salah_baris = []
    salah_laju = []
    for idx, r in enumerate(rows, 2):
        hitung[(r["skenario"], r["storage"], r["versi_sumber"])].add(int(r["ulangan"]))
        f_sk = kolom.FAKTOR_SKENARIO[r["skenario"]]
        b = int(r["baris"])
        d = float(r["detik"])
        laju = float(r["baris_per_detik"])
        if b != JUMLAH_BARIS_S1 * f_sk:
            salah_baris.append(idx)
        laju_h = b / d if d > 0 else -1.0
        if d <= 0 or abs(laju - laju_h) / laju_h > 0.001:
            salah_laju.append(idx)
    wajib = []
    for s in ("s1", "s2", "s3", "s4"):
        wajib.extend([(s, "delta", "csv"), (s, "parquet", "csv"), (s, "redis", "v0"), (s, "redis", "v5")])
    kurang = [k for k in wajib if hitung[k] != {1, 2, 3}]
    return [
        ("C40 kelengkapan 48 baris results/load.csv", len(rows) == 48 and not kurang, f"baris={len(rows)} kurang={kurang[:5]}"),
        ("C40 konsistensi baris dan laju 0,1%", not salah_baris and not salah_laju, f"salah_baris={len(salah_baris)} salah_laju={len(salah_laju)}"),
    ]


def periksa_c41(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p = root / "results" / "q5.csv"
    if not p.is_file():
        return [("C41 results/q5.csv lengkap", False, f"berkas tidak ada: {p}")]
    with p.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        rows = list(reader)
    if header != catat.KOLOM_RESULTS["q5.csv"]:
        return [("C41 header results/q5.csv", False, f"header salah: {header}")]
    kunci_ada = set()
    salah_angka = []
    for idx, r in enumerate(rows, 2):
        sk, st, put, var = r["skenario"], r["storage"], r["putaran"], r["varian"]
        kunci_ada.add((sk, st, put, var))
        bk = int(r["baris_koreksi"])
        fd = int(r["file_ditambah"])
        fh = int(r["file_dihapus"])
        dt = float(r["detik"])
        if bk <= 0 or fd <= 0 or fh <= 0 or dt <= 0:
            salah_angka.append(idx)
        if var == "tersebar" and bk != TARGET_KOREKSI_T4A[sk][put]:
            salah_angka.append(idx)
        if st == "delta" and int(r["baris_diperbarui"]) != bk:
            salah_angka.append(idx)
    wajib = set()
    for sk in ("s1", "s2", "s3", "s4"):
        for st in ("delta", "parquet"):
            for put in ("r1", "r2", "r3", "r4", "r5"):
                wajib.add((sk, st, put, "tersebar"))
            for put in ("r3", "r4", "r5"):
                wajib.add((sk, st, put, "terkumpul"))
    kurang = sorted(wajib - kunci_ada)
    return [
        ("C41 kelengkapan 64 baris results/q5.csv", len(rows) == 64 and not kurang, f"baris={len(rows)} kurang={kurang[:5]}"),
        ("C41 nilai koreksi dan metrik q5.csv cocok T4a", not salah_angka, f"salah={len(salah_angka)}"),
    ]


def periksa_c42(root: Path = ROOT, minggu: int = 2) -> list[tuple[str, bool, str]]:
    tahap = "v0" if minggu == 1 else "semua"
    hasil = ukuran.periksa_ukuran_csv(root / "results" / "ukuran.csv", tahap_wajib=tahap)
    return [(f"C42 {n}", ok, r) for n, ok, r in hasil]


def periksa_c43(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    hasil = []
    for sk in ("s1", "s2", "s3", "s4"):
        wajib = (
            f"[ LULUS ] {sk} redis hangat K1 Q1 sama di tiga storage",
            f"[ LULUS ] {sk} redis hangat K1 Q2g sama di tiga storage",
            f"[ LULUS ] {sk} redis hangat K1 Q2n sama di tiga storage",
            f"[ LULUS ] {sk} redis hangat K1 Q3 sama di tiga storage",
            "KESIMPULAN Q1_Q3: LULUS",
        )
        if sk == "s1":
            wajib = wajib + ("terbaca=5001 target=5001", "K3 Q2g S1 sama dengan A4 v5")
        ok, ket = _cek_log_lulus(root, f"docs/bukti/uas/Q13_{sk}.log", wajib)
        hasil.append((f"C43 kesamaan 3 storage Q1 sampai Q3 {sk}", ok, ket))
    return hasil


def periksa_c44(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    hasil = q1_q3.periksa_q1_q3_csv(root / "results" / "q1_q3.csv")
    return [(f"C44 {n}", ok, r) for n, ok, r in hasil]


def periksa_c45(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    dir_m1 = root / "results" / "docker_stats"
    if not dir_m1.is_dir():
        return [("C45 direktori results/docker_stats ada", False, f"tidak ditemukan: {dir_m1}")]
    berkas = sorted(dir_m1.glob("*.csv"))
    if not berkas:
        return [("C45 berkas M1 tersedia", False, "tidak ada CSV di results/docker_stats")]
    sesi_wajib = []
    for s in ("s1", "s2", "s3", "s4"):
        sesi_wajib.extend([
            f"L1_delta_{s}", f"L1_parquet_{s}", f"L1_redis_{s}_v0", f"L1_redis_{s}_v5",
            f"Q4_v0_{s}", f"Q4_v5_{s}", f"Q5_{s}", f"Q5_terkumpul_{s}", f"Q6_{s}", f"Q13_{s}",
        ])
    hilang = [sesi for sesi in sesi_wajib if not list(dir_m1.glob(f"{sesi}_*.csv"))]
    gagal = []
    for b in berkas:
        res = docker_stats.periksa_berkas(b)
        if not all(ok for _, ok, _ in res):
            gagal.append((b.name, [x for x in res if not x[1]]))
    return [
        ("C45 kelengkapan sesi wajib M1", not hilang, f"total_berkas={len(berkas)} hilang={hilang[:5]}"),
        ("C45 semua berkas M1 lulus kerapatan, 4 container, tanpa dashboard", not gagal, f"gagal={gagal[:3]}"),
    ]


def periksa_c46(root: Path = ROOT, minggu: int = 2) -> list[tuple[str, bool, str]]:
    versi = "v0" if minggu == 1 else "semua"
    hasil = q4.periksa_q4_csv(root / "results" / "q4.csv", versi_wajib=versi)
    return [(f"C46 {n}", ok, r) for n, ok, r in hasil]


def periksa_c47(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p = root / "results" / "q6.csv"
    if not p.is_file():
        return [("C47 results/q6.csv ada", False, f"berkas tidak ada: {p}")]
    with p.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        rows = list(reader)
    if header != catat.KOLOM_RESULTS["q6.csv"]:
        return [("C47 header results/q6.csv", False, f"header salah: {header}")]
    hitung: dict[tuple[str, str, str], int] = defaultdict(int)
    jawaban: dict[tuple[str, str], set[tuple[int, int]]] = defaultdict(set)
    salah_prep = []
    salah_ms = []
    for idx, r in enumerate(rows, 2):
        sk, st, c = r["skenario"], r["storage"], r["cache"]
        hitung[(sk, st, c)] += 1
        jawaban[(sk, st)].add((int(r["selisih_korban"]), int(r["baris_berubah"])))
        if float(r["ms"]) <= 0:
            salah_ms.append(idx)
        if st == "delta" and (r["persiapan_byte"] != "" or r["persiapan_detik"] != ""):
            salah_prep.append(idx)
        if st == "parquet" and (not r["persiapan_byte"] or int(r["persiapan_byte"]) <= 0):
            salah_prep.append(idx)
    kurang = []
    for sk in ("s1", "s2", "s3", "s4"):
        for st in ("delta", "parquet"):
            for c, n_w in (("hangat", 10), ("dingin", 3)):
                if hitung[(sk, st, c)] != n_w:
                    kurang.append(f"{sk}/{st}/{c}={hitung[(sk, st, c)]}")
    beda_dp = [sk for sk in ("s1", "s2", "s3", "s4") if len(jawaban[(sk, "delta")]) != 1 or jawaban[(sk, "delta")] != jawaban[(sk, "parquet")]]
    return [
        ("C47 kelengkapan 104 baris results/q6.csv", len(rows) == 104 and not kurang, f"baris={len(rows)} kurang={kurang[:5]}"),
        ("C47 Delta sama dengan Parquet dan kolom persiapan sah", not beda_dp and not salah_prep and not salah_ms, f"beda_dp={beda_dp} salah_prep={len(salah_prep)} salah_ms={len(salah_ms)}"),
    ]


# ------------------------------------------------------------------ C50..C59 (T5, A1..B4)

def periksa_c50(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    ok_log, ket_log = _cek_log_lulus(root, "docs/bukti/uas/T5_cek_semua.log", ("KESIMPULAN T5 cek_agregat: LULUS",))
    dir_an = root / "results" / "analitik"
    hilang = [f"{k}.csv" for k in KODE_ANALITIK_CSV if not (dir_an / f"{k}.csv").is_file()]
    ok_kubus = False
    ok_ak = False
    if not hilang:
        n_kubus = sum(1 for r in _baca_csv(dir_an / "kubus.csv") if r["versi"] == "v0")
        n_ak = sum(1 for r in _baca_csv(dir_an / "akurasi.csv") if r["versi"] == "v0")
        ok_kubus = n_kubus == KUBUS_V0_ACUAN
        ok_ak = n_ak == AKURASI_V0_ACUAN
    return [
        ("C50 log analitik/cek_agregat.py LULUS", ok_log, ket_log),
        ("C50 11 CSV agregat ada serta kubus 4341 dan akurasi 569", not hilang and ok_kubus and ok_ak, f"hilang={hilang} kubus_ok={ok_kubus} akurasi_ok={ok_ak}"),
    ]


def periksa_c51(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    ok, ket = _cek_log_lulus(root, "docs/bukti/uas/T5_cek_semua.log", ("Delta sama dengan Parquet", "B3-5", "KESIMPULAN T5 cek_agregat: LULUS"))
    return [("C51 agregat v5 Delta sama dengan Parquet dan B3 sesuai", ok, ket)]


def periksa_c52(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    ok, ket = _cek_log_lulus(root, "docs/bukti/uas/T5_v0_k5_s4.log", ("K5 agregat S4 (filter asli) identik dengan S1: diperiksa=10 berbeda=[]", "KESIMPULAN T5 cek_agregat: LULUS"))
    return [("C52 agregat v0 S4 filter baris asli sama dengan S1", ok, ket)]


def periksa_c53(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    dir_g = root / "results" / "analitik" / "grafik"
    hilang = [f"{k}.png" for k in KODE_ANALITIK if not (dir_g / f"{k}.png").is_file() or (dir_g / f"{k}.png").stat().st_size == 0]
    return [("C53 9 grafik PNG A1 sampai B4 tersedia", not hilang, f"hilang={hilang}")]


def periksa_c54(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p_a1 = root / "results" / "analitik" / "a1.csv"
    p_a2 = root / "results" / "analitik" / "a2.csv"
    if not p_a1.is_file() or not p_a2.is_file():
        return [("C54 A1 dan A2 tersedia", False, "a1.csv atau a2.csv tidak ada")]
    r_a1 = _baca_csv(p_a1)
    j_v0 = sum(int(r["jumlah"]) for r in r_a1 if r["versi"] == "v0")
    k_v0 = sum(int(r["korban"]) for r in r_a1 if r["versi"] == "v0" and r["korban"] != "")
    j_v5 = sum(int(r["jumlah"]) for r in r_a1 if r["versi"] == "v5")
    thn_v0 = {int(r["tahun"]) for r in r_a1 if r["versi"] == "v0"}

    r_a2 = _baca_csv(p_a2)
    bln_v0: dict[int, int] = defaultdict(int)
    bln_v5: dict[int, int] = defaultdict(int)
    for r in r_a2:
        if r["versi"] == "v0":
            bln_v0[int(r["bulan"])] += int(r["jumlah"])
        elif r["versi"] == "v5":
            bln_v5[int(r["bulan"])] += int(r["jumlah"])
    ok_a1 = j_v0 == JUMLAH_BARIS_S1 and k_v0 == TOTAL_KORBAN_S1_V0 and j_v5 == JUMLAH_BARIS_S1 and len(thn_v0) == 21
    ok_a2 = bln_v0 == bln_v5 and bln_v0.get(7) == 1294
    return [
        ("C54 A1 total v0 11033/31061, v5 11033, 21 tahun", ok_a1, f"v0={j_v0}/{k_v0} v5={j_v5} tahun={len(thn_v0)}"),
        ("C54 A2 bulanan v0 sama dengan v5 dan Juli 1294", ok_a2, f"sama={bln_v0 == bln_v5} juli={bln_v0.get(7)}"),
    ]


def periksa_c55(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p_a3 = root / "results" / "analitik" / "a3.csv"
    p_a4 = root / "results" / "analitik" / "a4.csv"
    if not p_a3.is_file() or not p_a4.is_file():
        return [("C55 A3 dan A4 tersedia", False, "a3.csv atau a4.csv tidak ada")]
    r_a3 = _baca_csv(p_a3)
    top5_v0 = [(r["kode"], int(r["jumlah"])) for r in r_a3 if r["versi"] == "v0" and r["kode"] != "XX"][:5]
    top5_v5 = [(r["kode"], int(r["jumlah"])) for r in r_a3 if r["versi"] == "v5" and r["kode"] != "XX"][:5]
    r_a4 = _baca_csv(p_a4)
    g_v0 = [(int(r["event_id"]), int(r["korban"])) for r in sorted((x for x in r_a4 if x["versi"] == "v0" and x["lingkup"] == "global"), key=lambda x: int(x["peringkat"]))]
    g_v5 = [(int(r["event_id"]), int(r["korban"])) for r in sorted((x for x in r_a4 if x["versi"] == "v5" and x["lingkup"] == "global"), key=lambda x: int(x["peringkat"]))]
    return [
        ("C55 A3 lima kode teratas v0 dan v5", top5_v0 == A3_TOP5_V0 and top5_v5 == A3_TOP5_V5, f"v0={top5_v0} v5={top5_v5}"),
        ("C55 A4 10 teratas global v0 dan v5", g_v0 == A4_GLOBAL_V0_ACUAN and len(g_v5) == 10 and g_v5[0] == (4924, 5001), f"v0_ok={g_v0 == A4_GLOBAL_V0_ACUAN} v5_top1={g_v5[:1]}"),
    ]


def periksa_c56(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p = root / "results" / "analitik" / "a5.csv"
    if not p.is_file():
        return [("C56 A5 tersedia", False, "a5.csv tidak ada")]
    v0: dict[str, int] = defaultdict(int)
    v5: dict[str, int] = defaultdict(int)
    for r in _baca_csv(p):
        if r["versi"] == "v0":
            v0[r["pemicu"]] += int(r["jumlah"])
        elif r["versi"] == "v5":
            v5[r["pemicu"]] += int(r["jumlah"])
    ok_v0 = all(v0.get(k) == val for k, val in A5_V0_ACUAN.items())
    ok_v5 = v5.get("unknown", 0) == 2482 and sum(v5.values()) == JUMLAH_BARIS_S1
    return [("C56 A5 komposisi pemicu v0 dan perubahan R5 v5", ok_v0 and ok_v5, f"v0_ok={ok_v0} v5_unknown={v5.get('unknown')}")]


def periksa_c57(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p_b1 = root / "results" / "analitik" / "b1.csv"
    p_b2 = root / "results" / "analitik" / "b2.csv"
    if not p_b1.is_file() or not p_b2.is_file():
        return [("C57 B1 dan B2 tersedia", False, "b1.csv atau b2.csv tidak ada")]
    r_b1 = [r for r in _baca_csv(p_b1) if r["versi"] == "v0"]
    tot_terisi = sum(int(r["terisi"]) for r in r_b1)
    tot_korban = sum(int(r["total_korban"]) for r in r_b1)
    tot_berkorban = sum(round(float(r["proporsi_berkorban"]) * int(r["terisi"])) for r in r_b1 if r["proporsi_berkorban"] != "")
    ok_b1 = tot_terisi == 9648 and tot_berkorban == 2442 and tot_korban == TOTAL_KORBAN_S1_V0

    r_b2 = [r for r in _baca_csv(p_b2) if r["versi"] == "v0"]
    peta_sumber = {int(r["tahun"]): int(r["sumber"]) for r in r_b2}
    tot_j = sum(int(r["jumlah"]) for r in r_b2)
    ok_b2 = peta_sumber == B2_SUMBER_ACUAN and tot_j == 10988
    return [
        ("C57 B1 dasar hitung v0 9648 terisi dan 2442 > 0", ok_b1, f"terisi={tot_terisi} berkorban={tot_berkorban} korban={tot_korban}"),
        ("C57 B2 sumber 2007..2017 dan 10988 kejadian", ok_b2, f"jumlah={tot_j} sumber_cocok={peta_sumber == B2_SUMBER_ACUAN}"),
    ]


def periksa_c58(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p = root / "results" / "analitik" / "b3.csv"
    if not p.is_file():
        return [("C58 B3 tersedia", False, "b3.csv tidak ada")]
    aktual = {r["ukuran"]: (int(r["nilai_v0"]), int(r["nilai_v5"]), int(r["selisih"])) for r in _baca_csv(p)}
    ok = aktual == B3_ACUAN
    return [("C58 B3 seluruh 6 ukuran v0 dibanding v5 cocok", ok, f"cocok={ok} ukuran={sorted(aktual)}")]


def periksa_c59(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p_b4 = root / "results" / "analitik" / "b4.csv"
    p_a3 = root / "results" / "analitik" / "a3.csv"
    p_ak = root / "results" / "analitik" / "akurasi.csv"
    if not (p_b4.is_file() and p_a3.is_file() and p_ak.is_file()):
        return [("C59 B4, A3, dan akurasi tersedia", False, "berkas tidak lengkap")]
    r_b4 = _baca_csv(p_b4)
    r_a3 = _baca_csv(p_a3)
    r_ak = _baca_csv(p_ak)
    n_ak_v0 = sum(1 for r in r_ak if r["versi"] == "v0")
    prop_ok = all(0.0 <= float(r["proporsi_exact"]) <= 1.0 and 0.0 <= float(r["proporsi_25km_lebih"]) <= 1.0 for r in r_b4)
    peta_b4 = {(r["versi"], r["kode"]): int(r["jumlah"]) for r in r_b4}
    peta_a3 = {(r["versi"], r["kode"]): int(r["jumlah"]) for r in r_a3}
    ok = n_ak_v0 == AKURASI_V0_ACUAN and prop_ok and peta_b4 == peta_a3
    return [("C59 B4 569 kombinasi v0, proporsi [0,1], dan jumlah cocok A3", ok, f"ak_v0={n_ak_v0} prop_ok={prop_ok} cocok_a3={peta_b4 == peta_a3}")]


# ------------------------------------------------------------------ C60..C62 (T6), C70..C76 (T7, D1..D5)

def periksa_c60(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    hasil = []
    for sk in ("s1", "s2", "s3", "s4"):
        ok, ket = _cek_log_lulus(root, f"docs/bukti/uas/T6_{sk}_v5.log", ("KESIMPULAN T6: LULUS",))
        hasil.append((f"C60 kunci Redis {sk} v5 (log T6)", ok, ket))
    ok_d, ket_d = _cek_log_lulus(root, "docs/bukti/uas/T6_s1_v5_dashboard.log", ("glc:current bernilai 5", "KESIMPULAN T6: LULUS"))
    hasil.append(("C60 glc:current v5 aktif untuk dashboard", ok_d, ket_d))
    return hasil


def periksa_c61(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    ok, ket = _cek_log_lulus(
        root,
        "docs/bukti/uas/T6_s1_v0_dashboard.log",
        ("jumlah=355", "korban=1697", "kubus=4341", "akurasi=569", "KESIMPULAN T6: LULUS"),
    )
    return [("C61 kunci agregat S1 v0 (ID 355/1697, kubus 4341, akurasi 569)", ok, ket)]


def periksa_c62(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    logs = ("T6_s4_v0.log", "T6_s1_v5.log", "T6_s4_v5.log", "T6_s1_v0_dashboard.log", "T6_s1_v5_dashboard.log")
    salah = []
    for nama in logs:
        ok, _ = _cek_log_lulus(root, f"docs/bukti/uas/{nama}", ("K8 database UTS (db 0) tidak tersentuh", "KESIMPULAN T6: LULUS"))
        if not ok:
            salah.append(nama)
    return [("C62 database 0 tidak berubah selama muat UAS", not salah, f"salah={salah}")]


def periksa_c71(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    dir_dash = root / "dashboard"
    if not dir_dash.is_dir():
        return [("C71 direktori dashboard ada", False, f"tidak ada: {dir_dash}")]
    temuan = []
    for berkas in sorted(dir_dash.rglob("*.py")):
        pohon = ast.parse(_baca_teks(berkas), filename=str(berkas))
        for node in ast.walk(pohon):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                if node.func.attr in PERINTAH_TULIS_REDIS:
                    temuan.append(f"{berkas.relative_to(dir_dash)}:{node.lineno} .{node.func.attr}()")
    p_data = dir_dash / "data.py"
    teks_data = _baca_teks(p_data) if p_data.is_file() else ""
    db_ok = 'REDIS_DB_UAS", "1"' in teks_data and "db <= 0" in teks_data
    return [
        ("C71 tidak ada perintah tulis Redis di dashboard/", not temuan, f"temuan={temuan}"),
        ("C71 koneksi dashboard bawaan database 1 dan tolak 0", db_ok, f"db_ok={db_ok}"),
    ]


def _periksa_bukti_dashboard(root: Path, kode: str, kelas_uji: str) -> list[tuple[str, bool, str]]:
    p = root / "docs" / "bukti" / "uas" / "D2_D5_dashboard.log"
    if not p.is_file():
        return [(f"{kode} bukti AppTest {kelas_uji}", False, "D2_D5_dashboard.log tidak ada")]
    teks = _baca_teks(p)
    # Cek bagian run utama (sebelum # Uji gagal D2) mengandung kelas_uji dan KESIMPULAN D2_D5: LULUS.
    bagian_utama = teks.split("# Uji gagal D2")[0]
    ok = kelas_uji in bagian_utama and "OK" in bagian_utama and "KESIMPULAN D2_D5: LULUS" in teks
    return [(f"{kode} AppTest {kelas_uji} lulus", ok, f"kelas_uji={kelas_uji} kesimpulan_lulus={'KESIMPULAN D2_D5: LULUS' in teks}")]


def periksa_c70(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    return _periksa_bukti_dashboard(root, "C70", "UjiDashboardAppTest")


def periksa_c72(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    return _periksa_bukti_dashboard(root, "C72", "UjiDashboardD1")


def periksa_c73(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    return _periksa_bukti_dashboard(root, "C73", "UjiDashboardD2")


def periksa_c74(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    return _periksa_bukti_dashboard(root, "C74", "UjiDashboardD3")


def periksa_c75(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    return _periksa_bukti_dashboard(root, "C75", "UjiDashboardD4")


def periksa_c76(root: Path = ROOT, mode_data: bool = False) -> list[tuple[str, bool, str]]:
    return _periksa_bukti_dashboard(root, "C76", "UjiDashboardD5")


# ------------------------------------------------------------------ C80..C82 (Cadangan opsional)

def periksa_c80(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p = root / "results" / "gagal_tulis.md"
    if not p.is_file():
        return [("C80 cadangan G1", True, "tidak dikerjakan (results/gagal_tulis.md tidak ada)")]
    p_log = root / "docs" / "bukti" / "uas" / "G1_gagal_tulis.log"
    if p_log.is_file():
        import importlib.util

        spec = importlib.util.spec_from_file_location("g1_cek_mod", ROOT / "delta" / "gagal_tulis.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return [(f"C80 {n}", ok, r) for n, ok, r in mod.periksa_bukti_g1(p, p_log)]
    t = _baca_teks(p)
    ok = len(t.strip()) > 0 and "|" in t and "Delta" in t and "Parquet" in t
    return [("C80 results/gagal_tulis.md valid", ok, f"panjang={len(t)}")]


def periksa_c81(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p = root / "results" / "pemulihan.csv"
    if not p.is_file():
        return [("C81 cadangan P1", True, "tidak dikerjakan (results/pemulihan.csv tidak ada)")]
    import importlib.util

    spec = importlib.util.spec_from_file_location("p1_cek_mod", ROOT / "redis" / "pemulihan.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    hasil = [(f"C81 {n}", ok, r) for n, ok, r in mod.periksa_pemulihan_csv(p)]
    p_log = root / "docs" / "bukti" / "uas" / "P1_pemulihan.log"
    if p_log.is_file():
        ok_log, ket_log = _cek_log_lulus(root, "docs/bukti/uas/P1_pemulihan.log", ("K2 database UTS (db 0) aman", "KESIMPULAN P1: LULUS"))
        hasil.append(("C81 log P1 database 0 aman", ok_log, ket_log))
    return hasil


def periksa_c82(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    p = root / "results" / "konkurensi.csv"
    if not p.is_file():
        return [("C82 cadangan K1", True, "tidak dikerjakan (results/konkurensi.csv tidak ada)")]
    from benchmark import konkurensi

    return [(f"C82 {n}", ok, r) for n, ok, r in konkurensi.periksa_konkurensi_csv(p)]


# ------------------------------------------------------------------ C90, C91, C98, C99

def periksa_c90(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    r_dir = root / "results"
    return ringkas.periksa_ringkasan(r_dir, r_dir / "ringkasan.csv")


def periksa_c91(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    r_dir = root / "results"
    return nilai_hipotesis.periksa_hipotesis(r_dir, r_dir / "hipotesis.md")


def periksa_c98(root: Path = ROOT) -> list[tuple[str, bool, str]]:
    r_dir = root / "results"
    if not r_dir.is_dir():
        return [("C98 direktori results/ ada", False, "results/ tidak ditemukan")]
    asing = []
    for p in sorted(r_dir.rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(r_dir).as_posix()
        if rel in BERKAS_RESULTS_SAH:
            continue
        if rel.startswith("docker_stats/") and rel.endswith(".csv") and "/" not in rel[len("docker_stats/"):]:
            continue
        if rel.startswith("analitik/") and rel.endswith(".csv") and "/" not in rel[len("analitik/"):]:
            continue
        if rel.startswith("analitik/grafik/") and rel.endswith(".png") and "/" not in rel[len("analitik/grafik/"):]:
            continue
        asing.append(rel)
    return [("C98 results/ hanya berisi berkas kontrak bagian 2.4", not asing, f"asing={asing[:10]}")]


def _waktu_berkas_git(root: Path, rel: str) -> float | None:
    jalur = root / rel
    if not jalur.is_file():
        return None
    rc, st = _jalankan_cmd(["git", "-C", str(root), "status", "--porcelain", "--", rel], root, timeout=30)
    if rc != 0:
        return jalur.stat().st_mtime
    if st.strip():
        return jalur.stat().st_mtime
    rc2, ts = _jalankan_cmd(["git", "-C", str(root), "log", "-1", "--format=%ct", "--", rel], root, timeout=30)
    if rc2 == 0 and ts.strip().isdigit():
        return float(ts.strip())
    return jalur.stat().st_mtime


def periksa_c99(root: Path = ROOT, ketat: bool = False) -> list[tuple[str, bool, str]]:
    basi = []
    hilang = []
    diperiksa = 0
    for log_rel, daftar_kode in PETA_KESEGARAN_UAS:
        if not (root / log_rel).is_file():
            hilang.append(log_rel)
            continue
        diperiksa += 1
        t_log = _waktu_berkas_git(root, log_rel)
        if t_log is None:
            continue
        for k_rel in daftar_kode:
            t_kode = _waktu_berkas_git(root, k_rel)
            if t_kode is not None and t_kode > t_log + 1.0:
                basi.append(f"{log_rel} < {k_rel}")
    if hilang:
        return [("C99 kesegaran log bukti UAS", False, f"log hilang={hilang[:5]}")]
    if basi:
        ket = f"diperiksa={diperiksa} basi={basi[:5]}" + (" (GAGAL pada --ketat)" if ketat else " (PERINGATAN non-ketat)")
        return [("C99 kesegaran log bukti UAS", not ketat, ket)]
    return [("C99 kesegaran log bukti UAS", True, f"diperiksa={diperiksa} semua segar")]


# ------------------------------------------------------------------ DOC01..DOC06 (D33 --paket)

def _cek_hash_tinjauan(teks: str, berkas_ditinjau: Path) -> tuple[str, str]:
    """Periksa status tinjauan manusia dan kesegaran hash berkas yang ditinjau."""
    if not berkas_ditinjau.is_file():
        return "GAGAL", f"berkas tidak ada: {berkas_ditinjau.name}"
    hash_kini = sha256_berkas(berkas_ditinjau)
    if "Menunggu tinjauan manusia" in teks or "Belum diisi" in teks or "Belum dilakukan" in teks:
        return "BELUM TERBUKTI", "tinjauan manusia belum lengkap"
    # Cari baris hash tinjauan 64-hex yang dicatat pada dokumen.
    ditemukan_hash = re.findall(r"\b[0-9a-f]{64}\b", teks)
    if not ditemukan_hash:
        return "BELUM TERBUKTI", "tidak ada hash 64-hex bukti tinjauan"
    if hash_kini not in ditemukan_hash:
        return "GAGAL", f"hash berkas berubah sesudah tinjauan (kini={hash_kini[:12]}...)"
    return "LULUS", f"hash tinjauan cocok ({hash_kini[:12]}...)"


def periksa_doc01(root: Path = ROOT) -> list[tuple[str, str, str]]:
    p_kep = root / "docs" / "keputusan.md"
    p_ren = root / "docs" / "rencana-implementasi-uas.md"
    p_pen = root / "docs" / "rencana-penyesuaian-uas-19-11-2026.md"
    p_pak = root / "docs" / "paket-pengumpulan-uas.md"
    if not (p_kep.is_file() and p_ren.is_file() and p_pen.is_file()):
        return [("DOC01 dokumen keputusan dan jadwal tersedia", "GAGAL", "dokumen inti D33 hilang")]
    t_kep = _baca_teks(p_kep)
    t_ren = _baca_teks(p_ren)
    t_pen = _baca_teks(p_pen)
    ok_d33 = "D33" in t_kep
    ok_30 = "30 November" in t_ren and "30 November" in t_pen
    ok_x = all(f"X0{i}" in t_pen for i in range(1, 6))
    if not (ok_d33 and ok_30 and ok_x):
        return [("DOC01 keputusan D33, tenggat 30 November, dan X01..X05", "GAGAL", f"d33={ok_d33} tgl30={ok_30} x01_05={ok_x}")]
    t_pak = _baca_teks(p_pak) if p_pak.is_file() else ""
    if "Menunggu sinkronisasi eksternal" in t_pak or "ditunda" in t_pak.lower():
        return [
            ("DOC01 struktur repo D33, 30 November, X01..X05", "LULUS", "lengkap di repo"),
            ("DOC01 sinkronisasi eksternal dan tinjauan manusia", "BELUM TERBUKTI", "sinkronisasi GDocs/slide masih ditunda"),
        ]
    return [("DOC01 keputusan, jadwal, dan X01..X05", "LULUS", "lengkap")]


def periksa_doc02(root: Path = ROOT) -> list[tuple[str, str, str]]:
    p_log = root / "docs" / "bukti" / "uas" / "pemrosesan_spark.log"
    dir_p = root / "docs" / "bukti" / "uas" / "pemrosesan"
    if not p_log.is_file() or not dir_p.is_dir():
        return [("DOC02 bukti pemrosesan paralel P02", "GAGAL", "pemrosesan_spark.log atau folder pemrosesan/ tidak ada")]
    teks = _baca_teks(p_log)
    ada_explain = bool(list(dir_p.glob("*_explain.txt")))
    ada_jobs = bool(list(dir_p.glob("*_jobs.json")))
    ada_stages = bool(list(dir_p.glob("*_stages.json")))
    ada_action = "hasil_action" in teks and "maks_bersamaan=" in teks and "KESIMPULAN Q4: LULUS" in teks
    # Uji gagal: explain saja tanpa action dan bukti stage/jobs harus GAGAL.
    if not (ada_explain and ada_jobs and ada_stages and ada_action):
        return [("DOC02 bukti eksekusi nyata bukan explain saja", "GAGAL", f"explain={ada_explain} jobs={ada_jobs} stages={ada_stages} action={ada_action}")]
    p_pak = root / "docs" / "paket-pengumpulan-uas.md"
    t_pak = _baca_teks(p_pak) if p_pak.is_file() else ""
    if "| DOC02 | Menunggu tinjauan manusia" in t_pak:
        return [
            ("DOC02 bukti eksekusi paralel Spark (P02)", "LULUS", "explain, jobs.json, stages.json, dan action paralel tersedia"),
            ("DOC02 tinjauan manusia rencana vs eksekusi", "BELUM TERBUKTI", "menunggu tinjauan manusia pada paket-pengumpulan-uas.md"),
        ]
    return [("DOC02 eksekusi paralel Spark", "LULUS", "terpenuhi")]


def periksa_doc03(root: Path = ROOT) -> list[tuple[str, str, str]]:
    p = root / "docs" / "analisis-uas.md"
    if not p.is_file():
        return [("DOC03 docs/analisis-uas.md tersedia", "GAGAL", "berkas tidak ada")]
    teks = _baca_teks(p)
    kurang_entri = [k.upper() for k in KODE_ANALITIK if f"## {k.upper()}." not in teks and f"## {k.upper()} " not in teks]
    if kurang_entri:
        return [("DOC03 9 entri A1 sampai B4", "GAGAL", f"entri hilang={kurang_entri}")]
    # Uji gagal narasi: menolak klaim record S4 sebagai kejadian nyata.
    pola_terlarang = re.search(r"1\.103\.300\s+kejadian\s+nyata|record\s+s4\s+adalah\s+kejadian\s+nyata", teks, re.IGNORECASE)
    if pola_terlarang:
        return [("DOC03 batas narasi baris asli", "GAGAL", f"narasi menyamakan S4 dengan kejadian nyata: {pola_terlarang.group(0)}")]
    if "Belum ada hasil" in teks:
        return [("DOC03 kelengkapan hasil entri", "GAGAL", "masih ada entri bertanda Belum ada hasil")]
    st_tinjau, ket_tinjau = _cek_hash_tinjauan(teks, p)
    return [
        ("DOC03 struktur 9 entri A1 sampai B4 dan batas narasi", "LULUS", "9 entri lengkap dengan hasil dan batas"),
        ("DOC03 tinjauan manusia narasi", st_tinjau, ket_tinjau),
    ]


def periksa_doc04(root: Path = ROOT) -> list[tuple[str, str, str]]:
    p_log = root / "docs" / "bukti" / "uas" / "D2_D5_dashboard.log"
    if not p_log.is_file():
        return [("DOC04 bukti AppTest dashboard", "GAGAL", "D2_D5_dashboard.log tidak ada")]
    teks = _baca_teks(p_log)
    ok_app = (
        "test_doc04_label_versi_salah_ditolak_di_semua_halaman_berversi" in teks
        and "test_d1_doc04_hasil_filter_kosong_dan_korban_semua_kosong" in teks
        and "KESIMPULAN D2_D5: LULUS" in teks
    )
    if not ok_app:
        return [("DOC04 AppTest cakupan, versi salah, dan kosong vs nol", "GAGAL", "bukti AppTest DOC04 tidak lengkap")]
    p_pak = root / "docs" / "paket-pengumpulan-uas.md"
    t_pak = _baca_teks(p_pak) if p_pak.is_file() else ""
    if "| DOC04 | Menunggu tinjauan" in t_pak:
        return [
            ("DOC04 AppTest cakupan, label versi, dan kosong vs nol", "LULUS", "lulus pada D2_D5_dashboard.log"),
            ("DOC04 tangkapan layar visual dan tinjauan teks", "BELUM TERBUKTI", "menunggu tangkapan layar visual dan tinjauan manusia"),
        ]
    return [("DOC04 cakupan dashboard", "LULUS", "terpenuhi")]


def periksa_doc05(root: Path = ROOT) -> list[tuple[str, str, str]]:
    p = root / "docs" / "lifecycle-uas.md"
    if not p.is_file():
        return [("DOC05 docs/lifecycle-uas.md tersedia", "GAGAL", "berkas tidak ada")]
    teks = _baca_teks(p)
    tahap_wajib = (
        "Evaluasi kasus bisnis", "Identifikasi data", "Akuisisi dan penyaringan",
        "Ekstraksi", "Validasi dan pembersihan", "Agregasi dan representasi",
        "Analisis", "Visualisasi", "Pemanfaatan hasil",
    )
    kurang = [t for t in tahap_wajib if t not in teks]
    if kurang:
        return [("DOC05 9 tahap lifecycle termasuk pemanfaatan", "GAGAL", f"tahap hilang={kurang}")]
    # Uji gagal: nomor database Redis tidak boleh diklaim sebagai kontrol akses pengguna.
    klaim_salah = re.search(r"database\s+redis\s+(adalah|merupakan)\s+kontrol\s+akses", teks, re.IGNORECASE)
    if klaim_salah or "bukan kontrol akses" not in teks.lower():
        return [("DOC05 batas keamanan Redis DB", "GAGAL", "tidak menyatakan bahwa database Redis bukan kontrol akses pengguna")]
    st_tinjau, ket_tinjau = _cek_hash_tinjauan(teks, p)
    return [
        ("DOC05 9 tahap lifecycle, 5V, pemanfaatan, dan batas keamanan", "LULUS", "struktur lengkap"),
        ("DOC05 tinjauan manusia dan verifikasi ketentuan dataset", st_tinjau, ket_tinjau),
    ]


def periksa_doc06(root: Path = ROOT) -> list[tuple[str, str, str]]:
    p = root / "docs" / "paket-pengumpulan-uas.md"
    if not p.is_file():
        return [("DOC06 docs/paket-pengumpulan-uas.md tersedia", "GAGAL", "berkas tidak ada")]
    teks = _baca_teks(p)
    baris_manifest = re.findall(r"^\|\s*`([^`]+)`\s*\|\s*(\d+)\s*\|\s*`([0-9a-f]{64})`\s*\|", teks, re.MULTILINE)
    if not baris_manifest:
        return [("DOC06 tabel manifest hash berkas", "GAGAL", "tidak ada entri hash SHA-256 pada manifest")]
    salah_hash = []
    for rel, uk_str, sha_cat in baris_manifest:
        fp = root / rel
        if not fp.is_file():
            salah_hash.append(f"{rel}: hilang")
            continue
        if fp.stat().st_size != int(uk_str) or sha256_berkas(fp) != sha_cat:
            salah_hash.append(f"{rel}: ukuran/hash beda")
    if salah_hash:
        return [("DOC06 verifikasi ukuran dan SHA-256 manifest", "GAGAL", f"tidak cocok={salah_hash[:5]}")]
    hasil = [("DOC06 verifikasi ukuran dan SHA-256 manifest", "LULUS", f"{len(baris_manifest)} berkas cocok 100%")]
    belum = []
    for penanda in ("Belum dibuat dan belum dirender", "Belum diukur", "Belum diverifikasi untuk paket UAS", "Menunggu tinjauan manusia"):
        if penanda in teks:
            belum.append(penanda)
    if belum:
        hasil.append(("DOC06 media PDF, video, latihan, dan tinjauan manusia", "BELUM TERBUKTI", f"terbuka={belum}"))
    else:
        hasil.append(("DOC06 media PDF, video, latihan, dan tinjauan manusia", "LULUS", "terpenuhi"))
    return hasil


# ------------------------------------------------------------------ Dispatcher

def jalankan_cek(kode: str, root: Path, mode_data: bool = False, minggu: int = 2, ketat: bool = False) -> list[tuple[str, str, str]]:
    """Kembalikan daftar (nama, status, rincian) dengan status LULUS, GAGAL, atau BELUM TERBUKTI."""
    if kode.startswith("DOC"):
        fn_doc = {
            "DOC01": periksa_doc01,
            "DOC02": periksa_doc02,
            "DOC03": periksa_doc03,
            "DOC04": periksa_doc04,
            "DOC05": periksa_doc05,
            "DOC06": periksa_doc06,
        }[kode]
        return fn_doc(root)

    peta_c = {
        "C01": lambda: periksa_c01(root),
        "C02": lambda: periksa_c02(root, mode_data=mode_data),
        "C03": lambda: periksa_c03(root),
        "C10": lambda: periksa_c10(root),
        "C11": lambda: periksa_c11(root),
        "C12": lambda: periksa_c12(root),
        "C13": lambda: periksa_c13(root, mode_data=mode_data),
        "C20": lambda: periksa_c20(root, mode_data=mode_data),
        "C21": lambda: periksa_c21(root, mode_data=mode_data),
        "C22": lambda: periksa_c22(root, mode_data=mode_data),
        "C23": lambda: periksa_c23(root, mode_data=mode_data),
        "C24": lambda: periksa_c24(root, mode_data=mode_data),
        "C30": lambda: periksa_c30(root, mode_data=mode_data),
        "C31": lambda: periksa_c31(root, mode_data=mode_data),
        "C32": lambda: periksa_c32(root, mode_data=mode_data),
        "C33": lambda: periksa_c33(root),
        "C34": lambda: periksa_c34(root, mode_data=mode_data),
        "C35": lambda: periksa_c35(root, mode_data=mode_data),
        "C36": lambda: periksa_c36(root, mode_data=mode_data),
        "C37": lambda: periksa_c37(root, mode_data=mode_data),
        "C40": lambda: periksa_c40(root),
        "C41": lambda: periksa_c41(root),
        "C42": lambda: periksa_c42(root, minggu=minggu),
        "C43": lambda: periksa_c43(root),
        "C44": lambda: periksa_c44(root),
        "C45": lambda: periksa_c45(root),
        "C46": lambda: periksa_c46(root, minggu=minggu),
        "C47": lambda: periksa_c47(root),
        "C50": lambda: periksa_c50(root),
        "C51": lambda: periksa_c51(root, mode_data=mode_data),
        "C52": lambda: periksa_c52(root, mode_data=mode_data),
        "C53": lambda: periksa_c53(root),
        "C54": lambda: periksa_c54(root),
        "C55": lambda: periksa_c55(root),
        "C56": lambda: periksa_c56(root),
        "C57": lambda: periksa_c57(root),
        "C58": lambda: periksa_c58(root),
        "C59": lambda: periksa_c59(root),
        "C60": lambda: periksa_c60(root, mode_data=mode_data),
        "C61": lambda: periksa_c61(root, mode_data=mode_data),
        "C62": lambda: periksa_c62(root, mode_data=mode_data),
        "C70": lambda: periksa_c70(root, mode_data=mode_data),
        "C71": lambda: periksa_c71(root),
        "C72": lambda: periksa_c72(root, mode_data=mode_data),
        "C73": lambda: periksa_c73(root, mode_data=mode_data),
        "C74": lambda: periksa_c74(root, mode_data=mode_data),
        "C75": lambda: periksa_c75(root, mode_data=mode_data),
        "C76": lambda: periksa_c76(root, mode_data=mode_data),
        "C80": lambda: periksa_c80(root),
        "C81": lambda: periksa_c81(root),
        "C82": lambda: periksa_c82(root),
        "C90": lambda: periksa_c90(root),
        "C91": lambda: periksa_c91(root),
        "C98": lambda: periksa_c98(root),
        "C99": lambda: periksa_c99(root, ketat=ketat),
    }
    return [(n, "LULUS" if ok else "GAGAL", r) for n, ok, r in peta_c[kode]()]


def daftar_cek_terpilih(args) -> tuple[list[str], list[str]]:
    """Tentukan daftar cek implementasi dan daftar cek DOC sesuai argumen CLI."""
    if args.cek:
        c_list = [x for x in args.cek if not x.startswith("DOC")]
        d_list = [x for x in args.cek if x.startswith("DOC")]
        return c_list, d_list

    if args.paket and not args.ketat and args.minggu is None and not args.data:
        return [], list(SEMUA_CEK_DOC)

    if args.minggu == 1:
        c_list = ["C01", "C03", "C10", "C11", "C12", "C24", "C42", "C46"]
        if args.data:
            c_list = ["C01", "C02", "C03", "C10", "C11", "C12", "C13", "C20", "C21", "C22", "C23", "C24", "C42", "C46", "C72"]
    elif args.minggu == 2 or args.ketat:
        c_list = list(SEMUA_CEK_BERKAS) + list(SEMUA_CEK_DATA)
        # Urutkan rapi C01..C99
        c_list = sorted(set(c_list))
    else:
        c_list = list(SEMUA_CEK_BERKAS)
        if args.data:
            c_list = sorted(set(c_list) | set(SEMUA_CEK_DATA))

    d_list = list(SEMUA_CEK_DOC) if (args.paket or args.ketat) else []
    return c_list, d_list


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Pemeriksa otomatis UAS (C01..C99 dan DOC01..DOC06).")
    p.add_argument("--cek", nargs="+", choices=list(SEMUA_CEK_SAH), help="Jalankan kode pemeriksaan tertentu")
    p.add_argument("--minggu", type=int, choices=[1, 2], help="Preset definisi selesai minggu 1 atau minggu 2")
    p.add_argument("--data", action="store_true", help="Ikut memeriksa data langsung di Docker/HDFS/Redis")
    p.add_argument("--paket", action="store_true", help="Jalankan pemeriksaan dokumentasi D33 (DOC01..DOC06)")
    p.add_argument("--ketat", action="store_true", help="Mode ketat: C99 basi GAGAL serta wajib lulus implementasi dan DOC01..DOC06")
    p.add_argument("--root", type=Path, default=ROOT, help="Akar repositori target (bawaan repositori ini)")
    p.add_argument("--log", type=Path, help="Salin keluaran ke berkas log (tidak boleh di results/)")
    a = p.parse_args(argv)

    if a.log:
        tujuan = (a.log if a.log.is_absolute() else ROOT / a.log).resolve()
        if tujuan == config.RESULTS_DIR.resolve() or config.RESULTS_DIR.resolve() in tujuan.parents:
            p.error("Log tidak boleh ditulis ke results")

    root = a.root.resolve()
    c_list, d_list = daftar_cek_terpilih(a)
    minggu_eff = a.minggu if a.minggu is not None else 2

    baris_keluar = [
        f"# Tanggal UTC {datetime.now(timezone.utc).isoformat()}",
        "# Pelaksana Project Lead bersama asisten, peran Performance Analyst",
        f"# Perintah python benchmark/periksa_uas.py {shlex.join(argv if argv is not None else sys.argv[1:])}",
        f"# Root {root}",
    ]

    hasil_impl = []
    for kode in c_list:
        for nama, status, rincian in jalankan_cek(kode, root, mode_data=a.data, minggu=minggu_eff, ketat=a.ketat):
            hasil_impl.append((nama, status, rincian))
            baris_keluar.append(f"[ {status} ] {nama}: {rincian}")

    hasil_doc = []
    for kode in d_list:
        for nama, status, rincian in jalankan_cek(kode, root, mode_data=a.data, minggu=minggu_eff, ketat=a.ketat):
            hasil_doc.append((nama, status, rincian))
            baris_keluar.append(f"[ {status} ] {nama}: {rincian}")

    lulus_impl = all(st == "LULUS" for _, st, _ in hasil_impl) if hasil_impl else True
    if hasil_doc:
        if any(st == "GAGAL" for _, st, _ in hasil_doc):
            status_paket = "GAGAL"
        elif any(st == "BELUM TERBUKTI" for _, st, _ in hasil_doc):
            status_paket = "BELUM TERBUKTI"
        else:
            status_paket = "LULUS"
    else:
        status_paket = "TIDAK DIPERIKSA"

    if hasil_impl:
        baris_keluar.append(f"STATUS IMPLEMENTASI: {'LULUS' if lulus_impl else 'GAGAL'}")
    if hasil_doc:
        baris_keluar.append(f"STATUS PAKET DOKUMENTASI: {status_paket}")

    if a.cek and len(a.cek) == 1 and a.cek[0] == "C01":
        baris_keluar.append(f"KESIMPULAN C01: {'LULUS' if lulus_impl else 'GAGAL'}")

    lulus_akhir = lulus_impl and (status_paket in ("LULUS", "TIDAK DIPERIKSA"))
    baris_keluar.append(f"KESIMPULAN PERIKSA_UAS: {'LULUS' if lulus_akhir else 'GAGAL'}")
    kode_keluar = 0 if lulus_akhir else 1
    baris_keluar.append(f"# Kode keluar {kode_keluar}")

    teks = "\n".join(baris_keluar) + "\n"
    print(teks, end="", flush=True)
    if a.log:
        tujuan = a.log if a.log.is_absolute() else ROOT / a.log
        tujuan.parent.mkdir(parents=True, exist_ok=True)
        tujuan.write_text(teks, encoding="utf-8")
    return kode_keluar


if __name__ == "__main__":
    sys.exit(main())
