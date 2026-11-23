"""Pemeriksa independen tabel agregat T5 terhadap CSV mentah (v0) dan Parquet S1 (v5) (Performance Analyst).

Jalankan dari akar repositori (di host atau container spark):
    docker compose exec -T spark python analitik/cek_agregat.py --versi v0 --log docs/bukti/uas/T5_cek_v0.log
    docker compose exec -T spark python analitik/cek_agregat.py --log docs/bukti/uas/T5_cek.log

Untuk v0, seluruh agregat dihitung ulang hanya dengan modul csv Python dari CSV mentah (pola D13).
"""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from analitik.agregat import (
    A1_V0_ACUAN,
    AKURASI_JAUH,
    AKURASI_V0_ACUAN,
    B2_JUMLAH_V0_ACUAN,
    KODE_PER_VERSI,
    KOLOM_AGREGAT,
    KUBUS_V0_ACUAN,
    TOTAL_KORBAN_V0_ACUAN,
)
from common import config
from common.kolom import JUMLAH_RECORD_DIHARAPKAN

KOLOM_FLOAT = {"rata_korban", "proporsi_berkorban", "proporsi_exact", "proporsi_25km_lebih"}
SUMBER_MENTAH_BAWAAN = ROOT / "data" / "raw" / "Global_Landslide_Catalog_Export_rows.csv"

# Angka acuan A1 sampai B4 v0 dari Lampiran B dan kartu A1 sampai B4.
SUMBER_TAHUN_ACUAN = {
    2007: 230, 2008: 300, 2009: 235, 2010: 605, 2011: 540,
    2012: 316, 2013: 462, 2014: 524, 2015: 636, 2016: 668, 2017: 700,
}
TOP10_GLOBAL_V0_ACUAN = [
    (1, 4924, 5000), (2, 6009, 2100), (3, 2218, 1765), (4, 1078, 491), (5, 4652, 430),
    (6, 2989, 424), (7, 1538, 388), (8, 2990, 378), (9, 10790, 329), (10, 10029, 312),
]
PEMICU_V0_ACUAN = {
    "downpour": 4680, "rain": 2592, "unknown": 1691,
    "continuous_rain": 748, "tropical_cyclone": 561, "kosong": 23,
}
NEGARA_TOP5_V0_ACUAN = [("US", 2992), ("IN", 1265), ("PH", 675), ("NP", 481), ("CN", 426)]


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


def hitung_agregat_python(baris_mentah: list[dict], label_versi: str = "v0") -> dict[str, dict]:
    """Hitung ulang semua 10 tabel agregat v0 hanya dengan pustaka standar Python (D13)."""
    a1_c = defaultdict(lambda: [0, 0])
    a2_c = defaultdict(int)
    a3_c = defaultdict(lambda: [0, 0])
    nama_per_kode = defaultdict(Counter)
    a5_c = defaultdict(int)
    b1_c = defaultdict(lambda: [0, 0, 0])  # terisi, total_korban, berkorban
    b2_j = defaultdict(int)
    b2_s = defaultdict(set)
    b4_c = defaultdict(lambda: [0, 0, 0])  # jumlah, exact, jauh
    kubus_c = defaultdict(lambda: [0, 0, 0, 0])  # jumlah, korban, berkorban, terisi
    akurasi_c = defaultdict(int)
    calon_a4 = []

    for r in baris_mentah:
        dt = datetime.strptime(r["event_date"], "%m/%d/%Y %I:%M:%S %p")
        tahun = dt.year
        bulan = dt.month
        eid = int(r["event_id"])
        kode = r["country_code"] if r["country_code"] != "" else "XX"
        negara = r["country_name"]
        kat = r["landslide_category"] if r["landslide_category"] != "" else "kosong"
        pemicu = r["landslide_trigger"] if r["landslide_trigger"] != "" else "kosong"
        ukuran = r["landslide_size"] if r["landslide_size"] != "" else "kosong"
        ak = r["location_accuracy"] if r["location_accuracy"] != "" else "kosong"
        judul = r["event_title"]
        sumber = r["source_name"]
        korban_ada = r["fatality_count"] != ""
        korban_val = int(r["fatality_count"]) if korban_ada else 0

        a1_c[(tahun, kat)][0] += 1
        a1_c[(tahun, kat)][1] += korban_val

        a2_c[(bulan, kode)] += 1

        a3_c[kode][0] += 1
        a3_c[kode][1] += korban_val
        if kode != "XX" and negara != "":
            nama_per_kode[kode][negara] += 1

        if korban_ada:
            calon_a4.append((korban_val, str(eid), eid, judul, kode))

        a5_c[(pemicu, ukuran)] += 1

        if korban_ada:
            b1_c[(pemicu, kat)][0] += 1
            b1_c[(pemicu, kat)][1] += korban_val
            if korban_val > 0:
                b1_c[(pemicu, kat)][2] += 1
        else:
            _ = b1_c[(pemicu, kat)]

        if 2007 <= tahun <= 2017:
            b2_j[tahun] += 1
            b2_s[tahun].add(sumber)

        b4_c[kode][0] += 1
        if ak == "exact":
            b4_c[kode][1] += 1
        if ak in AKURASI_JAUH:
            b4_c[kode][2] += 1

        k_item = kubus_c[(tahun, bulan, kode, kat, pemicu)]
        k_item[0] += 1
        k_item[1] += korban_val
        if korban_ada and korban_val > 0:
            k_item[2] += 1
        if korban_ada:
            k_item[3] += 1

        akurasi_c[(kode, ak)] += 1

    # Susun peta kunci -> baris dict untuk perbandingan eksak
    peta = {}

    peta["a1"] = {
        (label_versi, str(t), k): {"versi": label_versi, "tahun": str(t), "kategori": k, "jumlah": str(v[0]), "korban": str(v[1])}
        for (t, k), v in a1_c.items()
    }
    peta["a2"] = {
        (label_versi, str(b), kd): {"versi": label_versi, "bulan": str(b), "kode": kd, "jumlah": str(cnt)}
        for (b, kd), cnt in a2_c.items()
    }

    peta_a3 = {}
    for kd, v in a3_c.items():
        if kd == "XX":
            nama_utama = "Tanpa negara"
        else:
            cnts = nama_per_kode[kd]
            nama_utama = sorted(cnts.items(), key=lambda p: (-p[1], p[0]))[0][0] if cnts else kd
        peta_a3[(label_versi, kd)] = {
            "versi": label_versi, "kode": kd, "negara": nama_utama, "jumlah": str(v[0]), "korban": str(v[1]),
        }
    peta["a3"] = peta_a3

    # A4: skor turun, event_id sebagai teks turun (bagian 2.5)
    # Gunakan pembanding terbalik untuk string event_id agar persis sama dengan desc(cast(event_id as string))
    calon_a4_sorted = sorted(calon_a4, key=lambda x: (x[0], x[1]), reverse=True)
    peta_a4 = {}
    for idx, (krb, _, eid, judul, kd) in enumerate(calon_a4_sorted[:10], 1):
        peta_a4[(label_versi, "global", str(idx))] = {
            "versi": label_versi, "lingkup": "global", "peringkat": str(idx),
            "event_id": str(eid), "judul": judul, "korban": str(krb), "kode": kd,
        }
    per_kode = defaultdict(list)
    for item in calon_a4_sorted:
        if len(per_kode[item[4]]) < 10:
            per_kode[item[4]].append(item)
    for kd, items in per_kode.items():
        for idx, (krb, _, eid, judul, _) in enumerate(items, 1):
            peta_a4[(label_versi, kd, str(idx))] = {
                "versi": label_versi, "lingkup": kd, "peringkat": str(idx),
                "event_id": str(eid), "judul": judul, "korban": str(krb), "kode": kd,
            }
    peta["a4"] = peta_a4

    peta["a5"] = {
        (label_versi, pm, uk): {"versi": label_versi, "pemicu": pm, "ukuran": uk, "jumlah": str(cnt)}
        for (pm, uk), cnt in a5_c.items()
    }

    peta_b1 = {}
    for (pm, kat), (terisi, tot, berk) in b1_c.items():
        peta_b1[(label_versi, pm, kat)] = {
            "versi": label_versi, "pemicu": pm, "kategori": kat,
            "terisi": str(terisi), "total_korban": str(tot),
            "rata_korban": f"{tot / terisi:.6f}" if terisi > 0 else "",
            "proporsi_berkorban": f"{berk / terisi:.6f}" if terisi > 0 else "",
        }
    peta["b1"] = peta_b1

    peta["b2"] = {
        (label_versi, str(t)): {"versi": label_versi, "tahun": str(t), "jumlah": str(b2_j[t]), "sumber": str(len(b2_s[t]))}
        for t in range(2007, 2018)
    }

    peta["b4"] = {
        (label_versi, kd): {
            "versi": label_versi, "kode": kd, "jumlah": str(v[0]),
            "proporsi_exact": f"{v[1] / v[0]:.6f}",
            "proporsi_25km_lebih": f"{v[2] / v[0]:.6f}",
        }
        for kd, v in b4_c.items()
    }

    peta["kubus"] = {
        (label_versi, str(t), str(b), kd, kat, pm): {
            "versi": label_versi, "tahun": str(t), "bulan": str(b), "kode": kd, "kategori": kat, "pemicu": pm,
            "jumlah": str(v[0]), "korban": str(v[1]), "berkorban": str(v[2]), "terisi": str(v[3]),
        }
        for (t, b, kd, kat, pm), v in kubus_c.items()
    }

    peta["akurasi"] = {
        (label_versi, kd, ak): {"versi": label_versi, "kode": kd, "akurasi": ak, "jumlah": str(cnt)}
        for (kd, ak), cnt in akurasi_c.items()
    }
    return peta


KUNCI_TABEL = {
    "a1": ("versi", "tahun", "kategori"),
    "a2": ("versi", "bulan", "kode"),
    "a3": ("versi", "kode"),
    "a4": ("versi", "lingkup", "peringkat"),
    "a5": ("versi", "pemicu", "ukuran"),
    "b1": ("versi", "pemicu", "kategori"),
    "b2": ("versi", "tahun"),
    "b4": ("versi", "kode"),
    "kubus": ("versi", "tahun", "bulan", "kode", "kategori", "pemicu"),
    "akurasi": ("versi", "kode", "akurasi"),
}


def baca_csv_versi(jalur_csv: Path, kode: str, label_versi: str) -> tuple[bool, dict, str]:
    if not jalur_csv.is_file():
        return False, {}, f"berkas tidak ada: {jalur_csv}"
    with jalur_csv.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != KOLOM_AGREGAT[kode]:
            return False, {}, f"header salah: {reader.fieldnames}"
        peta = {}
        kunci_cols = KUNCI_TABEL[kode]
        for r in reader:
            if r["versi"] != label_versi:
                continue
            k = tuple(r[c] for c in kunci_cols)
            if k in peta:
                return False, {}, f"kunci ganda di {jalur_csv.name}: {k}"
            peta[k] = r
    return True, peta, f"terbaca {len(peta)} baris"


def bandingkan_peta(aktual: dict, acuan: dict, kode: str) -> tuple[bool, str]:
    kolom = KOLOM_AGREGAT[kode]
    k_aktual = set(aktual)
    k_acuan = set(acuan)
    if k_aktual != k_acuan:
        return False, f"jumlah_aktual={len(k_aktual)} jumlah_acuan={len(k_acuan)} hilang={len(k_acuan - k_aktual)} ekstra={len(k_aktual - k_acuan)}"
    beda = []
    for k in k_acuan:
        ra, rb = aktual[k], acuan[k]
        for c in kolom:
            va, vb = ra[c], rb[c]
            if c in KOLOM_FLOAT:
                if (va == "") != (vb == ""):
                    beda.append((k, c, va, vb))
                elif va != "" and abs(float(va) - float(vb)) > 1e-6:
                    beda.append((k, c, va, vb))
            else:
                if va != vb:
                    beda.append((k, c, va, vb))
        if len(beda) >= 5:
            break
    if beda:
        return False, f"selisih nilai contoh={beda[:3]}"
    return True, f"cocok penuh {len(acuan)} baris"


def periksa_v0(dir_hasil: Path, sumber_mentah: Path) -> list[tuple[str, bool, str]]:
    """Verifikasi seluruh tabel agregat v0 terhadap hitungan independen CSV mentah dan Lampiran B."""
    with sumber_mentah.open(encoding="utf-8", newline="") as f:
        baris_mentah = list(csv.DictReader(f))
    acuan_semua = hitung_agregat_python(baris_mentah, label_versi="v0")

    hasil = []
    peta_csv = {}
    for kd in KODE_PER_VERSI:
        ok_baca, data_csv, ket_baca = baca_csv_versi(dir_hasil / f"{kd}.csv", kd, "v0")
        if not ok_baca:
            hasil.append((f"K1 {kd} v0 sama dengan hitungan independen", False, ket_baca))
            continue
        peta_csv[kd] = data_csv
        ok_sama, ket_sama = bandingkan_peta(data_csv, acuan_semua[kd], kd)
        hasil.append((f"K1 {kd} v0 sama dengan hitungan independen", ok_sama, ket_sama))

    # K2 angka kunci v0 (rencana implementasi T5 kriteria 2 dan A1 sampai B4)
    if all(kd in peta_csv for kd in ("a1", "a3", "a4", "a5", "b1", "b2", "kubus", "akurasi")):
        tot_kej = sum(int(r["jumlah"]) for r in peta_csv["a1"].values())
        tot_krb = sum(int(r["korban"]) for r in peta_csv["a1"].values())
        hasil.append((
            "K2 angka kunci v0",
            (
                tot_kej == JUMLAH_RECORD_DIHARAPKAN
                and tot_krb == TOTAL_KORBAN_V0_ACUAN
                and len(peta_csv["kubus"]) == KUBUS_V0_ACUAN
                and len(peta_csv["akurasi"]) == AKURASI_V0_ACUAN
                and len(peta_csv["a1"]) == A1_V0_ACUAN
            ),
            (
                f"kejadian={tot_kej} korban={tot_krb} kubus={len(peta_csv['kubus'])} "
                f"akurasi={len(peta_csv['akurasi'])} a1={len(peta_csv['a1'])}"
            ),
        ))

        top5_a3 = sorted(
            ((r["kode"], int(r["jumlah"])) for r in peta_csv["a3"].values() if r["kode"] != "XX"),
            key=lambda x: (-x[1], x[0]),
        )[:5]
        hasil.append(("A3 lima kode teratas v0", top5_a3 == NEGARA_TOP5_V0_ACUAN, str(top5_a3)))

        top10_a4 = sorted(
            ((int(r["peringkat"]), int(r["event_id"]), int(r["korban"])) for r in peta_csv["a4"].values() if r["lingkup"] == "global"),
            key=lambda x: x[0],
        )
        hasil.append(("A4 10 teratas global v0", top10_a4 == TOP10_GLOBAL_V0_ACUAN, f"teratas={top10_a4[:3]}"))

        pemicu_sum = defaultdict(int)
        for r in peta_csv["a5"].values():
            pemicu_sum[r["pemicu"]] += int(r["jumlah"])
        ok_a5 = all(pemicu_sum[k] == v for k, v in PEMICU_V0_ACUAN.items())
        hasil.append(("A5 pemicu teratas v0", ok_a5, str({k: pemicu_sum[k] for k in PEMICU_V0_ACUAN})))

        b1_terisi = sum(int(r["terisi"]) for r in peta_csv["b1"].values())
        kubus_berk = sum(int(r["berkorban"]) for r in peta_csv["kubus"].values())
        hasil.append((
            "B1 dasar hitung v0",
            b1_terisi == 9648 and kubus_berk == 2442 and (b1_terisi - kubus_berk) == 7206,
            f"terisi={b1_terisi} lebih_dari_0={kubus_berk} nol={b1_terisi - kubus_berk}",
        ))

        b2_sumber = {int(r["tahun"]): int(r["sumber"]) for r in peta_csv["b2"].values()}
        b2_total = sum(int(r["jumlah"]) for r in peta_csv["b2"].values())
        hasil.append((
            "B2 sumber per tahun dan total 2007 sampai 2017",
            b2_sumber == SUMBER_TAHUN_ACUAN and b2_total == B2_JUMLAH_V0_ACUAN,
            f"total={b2_total} tahun={len(b2_sumber)}",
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
    p = argparse.ArgumentParser(description="Periksa tabel agregat results/analitik terhadap hitungan independen.")
    p.add_argument("--versi", choices=["v0", "v5", "semua"], default="v0")
    p.add_argument("--dir-hasil", type=Path, default=config.RESULTS_DIR / "analitik")
    p.add_argument("--sumber-mentah", type=Path, default=SUMBER_MENTAH_BAWAAN)
    p.add_argument("--banding-dir", type=Path, help="Bandingkan dua folder hasil CSV agregat (untuk uji K5 S4 vs S1)")
    p.add_argument("--uji-gagal-b3-v4", action="store_true", help="Uji gagal B3: hitung B3 memakai versionAsOf 4 (tanpa R5)")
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
    try:
        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Performance Analyst")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python analitik/cek_agregat.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        for name in ("analitik/cek_agregat.py", "analitik/agregat.py"):
            cetak(f"# SHA256 kode {name} {sha256_berkas(ROOT / name)}")
        cetak(f"# Dir_hasil {a.dir_hasil}")

        hasil = []
        if a.versi in ("v0", "semua"):
            hasil.extend(periksa_v0(a.dir_hasil, a.sumber_mentah))

        if a.banding_dir:
            beda_berkas = []
            for kd in KODE_PER_VERSI:
                f1 = a.dir_hasil / f"{kd}.csv"
                f2 = a.banding_dir / f"{kd}.csv"
                if not f1.is_file() or not f2.is_file() or f1.read_bytes() != f2.read_bytes():
                    beda_berkas.append(kd)
            hasil.append((
                "K5 agregat S4 (filter asli) identik dengan S1",
                len(beda_berkas) == 0,
                f"diperiksa={len(KODE_PER_VERSI)} berbeda={beda_berkas}",
            ))

        if a.versi in ("v5", "semua"):
            from pyspark.sql import functions as F
            from analitik.agregat import format_nilai_csv, hitung_b3, hitung_semua_versi
            from common.spark import buat_spark, jalur_ada

            jalur_pq = config.jalur_skenario("s1", "parquet")
            jalur_delta = config.jalur_skenario("s1", "delta")
            spark = buat_spark("T5-cek-agregat-v5", delta=True)
            try:
                if not jalur_ada(spark, jalur_pq):
                    hasil.append(("K3 Parquet S1 v5 ada", False, f"tidak ditemukan: {jalur_pq}"))
                else:
                    df_pq = spark.read.parquet(jalur_pq)
                    peta_pq = hitung_semua_versi(df_pq, "v5", filter_asli=True)
                    peta_v5_csv = {}
                    for kd in KODE_PER_VERSI:
                        ok_baca, data_csv, ket_baca = baca_csv_versi(a.dir_hasil / f"{kd}.csv", kd, "v5")
                        if not ok_baca:
                            hasil.append((f"K3 {kd} v5 Delta sama dengan Parquet", False, ket_baca))
                            continue
                        peta_v5_csv[kd] = data_csv
                        kunci_cols = KUNCI_TABEL[kd]
                        acuan_pq = {}
                        for row in peta_pq[kd].collect():
                            d = {c: format_nilai_csv(row[c]) for c in KOLOM_AGREGAT[kd]}
                            acuan_pq[tuple(d[c] for c in kunci_cols)] = d
                        ok_sama, ket_sama = bandingkan_peta(data_csv, acuan_pq, kd)
                        hasil.append((f"K3 {kd} v5 Delta sama dengan Parquet", ok_sama, ket_sama))

                    # Pemeriksaan A1 sampai B4 pada v5 (C54 sampai C59).
                    if "a1" in peta_v5_csv:
                        tot_v5 = sum(int(r["jumlah"]) for r in peta_v5_csv["a1"].values())
                        hasil.append(("A1-3 total kejadian v5 tetap 11.033", tot_v5 == JUMLAH_RECORD_DIHARAPKAN, f"total={tot_v5}"))

                    if "a2" in peta_v5_csv:
                        ok_a20, a2_v0, _ = baca_csv_versi(a.dir_hasil / "a2.csv", "a2", "v0")
                        if ok_a20:
                            b0 = defaultdict(int)
                            b5 = defaultdict(int)
                            for r in a2_v0.values():
                                b0[int(r["bulan"])] += int(r["jumlah"])
                            for r in peta_v5_csv["a2"].values():
                                b5[int(r["bulan"])] += int(r["jumlah"])
                            hasil.append(("A2-1 jumlah per bulan v5 sama dengan v0", dict(b0) == dict(b5), f"bulan_sama={dict(b0) == dict(b5)}"))

                    if "a3" in peta_v5_csv:
                        top5_v5 = sorted(
                            ((r["kode"], int(r["jumlah"])) for r in peta_v5_csv["a3"].values() if r["kode"] != "XX"),
                            key=lambda x: (-x[1], x[0]),
                        )[:5]
                        target_a3_v5 = [("US", 3605), ("IN", 1500), ("PH", 728), ("NP", 548), ("CN", 458)]
                        hasil.append(("A3-1 lima kode teratas v5", top5_v5 == target_a3_v5, f"terbaca={top5_v5}"))

                    if "b4" in peta_v5_csv and "a3" in peta_v5_csv:
                        prop_ok = all(
                            0.0 <= float(r["proporsi_exact"]) <= 1.0 and 0.0 <= float(r["proporsi_25km_lebih"]) <= 1.0
                            for r in peta_v5_csv["b4"].values()
                        )
                        j_b4 = {r["kode"]: int(r["jumlah"]) for r in peta_v5_csv["b4"].values()}
                        j_a3 = {r["kode"]: int(r["jumlah"]) for r in peta_v5_csv["a3"].values()}
                        hasil.append(("B4-2 proporsi dalam [0,1] dan jumlah per kode sama dengan a3 (v5)", prop_ok and j_b4 == j_a3, f"prop_ok={prop_ok} kode_sama={j_b4 == j_a3}"))

                    # Pemeriksaan B3-1 sampai B3-5 (C58) terhadap Delta dan tabel koreksi R1..R5 S1.
                    if a.uji_gagal_b3_v4:
                        # Uji gagal B3: bandingkan v0 dengan versionAsOf 4 (tanpa R5).
                        from common.kolom import KOLOM_BERSIH
                        df0 = spark.read.format("delta").option("versionAsOf", 0).load(jalur_delta).filter(~F.col("is_synthetic"))
                        df4 = spark.read.format("delta").option("versionAsOf", 4).load(jalur_delta).filter(~F.col("is_synthetic"))
                        kol_b = [c for c in KOLOM_BERSIH if c != "event_id"]
                        s0 = df0.select("event_id", F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit("\u0000")) for c in kol_b]).alias("s"))
                        s4 = df4.select("event_id", F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit("\u0000")) for c in kol_b]).alias("s"))
                        bb_v4 = int(s0.alias("a").join(s4.alias("b"), "event_id").filter(F.col("a.s") != F.col("b.s")).count())
                        peta_b3 = {"baris_berubah": (0, bb_v4, bb_v4)}
                    else:
                        b3_csv = a.dir_hasil / "b3.csv"
                        peta_b3 = {}
                        if b3_csv.is_file():
                            with b3_csv.open(encoding="utf-8", newline="") as f_b3:
                                for r in csv.DictReader(f_b3):
                                    peta_b3[r["ukuran"]] = (int(r["nilai_v0"]), int(r["nilai_v5"]), int(r["selisih"]))

                    # Acuan gabungan R1..R5 S1 untuk B3-3, B3-4, B3-5.
                    union_ids = None
                    for put in ("r1", "r2", "r3", "r4", "r5"):
                        df_p = spark.read.parquet(config.jalur_skenario("s1", f"koreksi/{put}")).select("event_id")
                        union_ids = df_p if union_ids is None else union_ids.union(df_p)
                    target_baris_berubah = int(union_ids.distinct().count())

                    df0_s1 = spark.read.format("delta").option("versionAsOf", 0).load(jalur_delta).filter(~F.col("is_synthetic"))
                    df_r3 = spark.read.parquet(config.jalur_skenario("s1", "koreksi/r3")).select("event_id")
                    target_exact_diff = int(
                        df_r3.join(df0_s1.select("event_id", "location_accuracy"), "event_id", "inner")
                        .filter(F.coalesce(F.col("location_accuracy"), F.lit("")) != "exact")
                        .count()
                    )
                    df_r4 = spark.read.parquet(config.jalur_skenario("s1", "koreksi/r4")).select("event_id", F.col("fatality_count").alias("k_fat"))
                    target_korban_diff = int(
                        df_r4.join(df0_s1.select("event_id", F.col("fatality_count").alias("t_fat")), "event_id", "inner")
                        .filter(F.col("t_fat").isNotNull())
                        .agg(F.sum(F.col("k_fat") - F.col("t_fat")).alias("d"))
                        .first()["d"] or 0
                    )

                    if not a.uji_gagal_b3_v4:
                        hasil.append(("B3-1 negara_kosong 1562 menjadi 54", peta_b3.get("negara_kosong") == (1562, 54, -1508), f"terbaca={peta_b3.get('negara_kosong')}"))
                        hasil.append(("B3-2 test 90 menjadi 0", peta_b3.get("test") == (90, 0, -90), f"terbaca={peta_b3.get('test')}"))
                        hasil.append(("B3-3 exact v5 minus v0 cocok R3 non-exact di v0", peta_b3.get("exact", (0, 0, -1))[2] == target_exact_diff, f"selisih={peta_b3.get('exact')} target_diff={target_exact_diff}"))
                        hasil.append(("B3-4 korban v5 minus v0 cocok T4b K5", peta_b3.get("korban", (0, 0, -1))[2] == target_korban_diff, f"selisih={peta_b3.get('korban')} target_diff={target_korban_diff}"))
                    hasil.append((
                        "B3-5 baris_berubah cocok gabungan R1..R5 S1",
                        peta_b3.get("baris_berubah", (0, -1, -1))[1] == target_baris_berubah,
                        f"terbaca={peta_b3.get('baris_berubah')} target={target_baris_berubah}",
                    ))
            finally:
                spark.stop()

        for nama, ok, rincian in hasil:
            cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {rincian}")
        kode = 0 if hasil and all(ok for _, ok, _ in hasil) else 1
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        cetak(f"KESIMPULAN T5 cek_agregat: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
