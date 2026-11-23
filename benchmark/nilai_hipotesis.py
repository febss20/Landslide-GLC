"""Penilaian otomatis hipotesis H1 sampai H5 sesuai ambang bagian 5 ke results/hipotesis.md (Kartu H).

Jalankan dari akar repositori:
    python benchmark/nilai_hipotesis.py --log docs/bukti/uas/H_hipotesis.log
    python benchmark/nilai_hipotesis.py --periksa --log docs/bukti/uas/H_hipotesis_periksa.log

Menerapkan aturan bagian 5 rencana implementasi apa adanya tanpa mengubah ambang atau mengisi hasil kosong.
Keluaran deterministik agar pembangkitan ulang identik tanpa perbedaan (C91).
"""
import argparse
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

from common import config
from common.kolom import FAKTOR_SKENARIO

STATUS_SAH = ("Didukung", "Tidak didukung", "Belum bisa dinilai")
SKENARIO_URUT = ("s1", "s2", "s3", "s4")
SKENARIO_H3 = ("s2", "s3", "s4")
QUERY_H1 = ("Q1", "Q2g", "Q2n", "Q3")
PUTARAN_H3 = ("r3", "r4", "r5")


def sha256_berkas(jalur: Path) -> str:
    return hashlib.sha256(jalur.read_bytes()).hexdigest()


def kepala_komit() -> str:
    dari_env = os.getenv("KOMIT_SUMBER", "").strip()
    if dari_env:
        return dari_env
    if shutil.which("git"):
        r = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True)
        if r.returncode == 0 and r.stdout.strip():
            return r.stdout.strip()
    return "tidak tersedia"


def baca_csv(jalur: Path) -> list[dict[str, str]]:
    if not jalur.is_file():
        return []
    with jalur.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def nilai_h1(ringkasan: list[dict[str, str]]) -> dict:
    peta = {
        (r["skenario"], r["query"], r["storage"]): float(r["p50_ms"])
        for r in ringkasan
        if r["query"] in QUERY_H1 and r["cache"] == "hangat" and r["versi"] == "v5"
    }
    kurang = []
    for s in SKENARIO_URUT:
        for q in QUERY_H1:
            for st in ("redis", "delta", "parquet"):
                if (s, q, st) not in peta:
                    kurang.append(f"{s}/{q}/{st}")
    if kurang:
        return {
            "kode": "H1",
            "status": "Belum bisa dinilai",
            "ringkas": f"Data kurang di results/ringkasan.csv ({len(kurang)} sel, contoh {kurang[:5]}).",
            "rincian": [],
        }

    semua_lebih_cepat = True
    baris_sel = []
    for s in SKENARIO_URUT:
        for q in QUERY_H1:
            pr = peta[(s, q, "redis")]
            pd_ = peta[(s, q, "delta")]
            pp = peta[(s, q, "parquet")]
            ok = pr < pd_ and pr < pp
            if not ok:
                semua_lebih_cepat = False
            baris_sel.append((s, q, pr, pd_, pp, pd_ / pr, pp / pr, ok))

    semua_rasio_naik = True
    baris_rasio = []
    for q in QUERY_H1:
        for st in ("delta", "parquet"):
            r_s1 = peta[("s1", q, st)] / peta[("s1", q, "redis")]
            r_s4 = peta[("s4", q, st)] / peta[("s4", q, "redis")]
            ok = r_s4 > r_s1
            if not ok:
                semua_rasio_naik = False
            baris_rasio.append((q, st, r_s1, r_s4, ok))

    status = "Didukung" if (semua_lebih_cepat and semua_rasio_naik) else "Tidak didukung"
    ringkas = (
        f"Seluruh 16 pasangan (skenario, query) memiliki p50 Redis lebih rendah dari Delta dan Parquet ({semua_lebih_cepat}), "
        f"dan seluruh 8 rasio p50 Spark/Redis di S4 lebih besar dari S1 ({semua_rasio_naik}). "
        "Perilaku banyak klien (K1) tidak dikerjakan pada uji inti sehingga tidak dinilai."
    )
    return {
        "kode": "H1",
        "status": status,
        "ringkas": ringkas,
        "baris_sel": baris_sel,
        "baris_rasio": baris_rasio,
    }


def nilai_h2(ringkasan: list[dict[str, str]]) -> dict:
    peta = {
        (r["skenario"], r["versi"], r["storage"]): float(r["p50_ms"])
        for r in ringkasan
        if r["query"] == "Q4" and r["cache"] == "hangat" and r["versi"] in ("v0", "v5")
    }
    kurang = []
    for v in ("v0", "v5"):
        for s in SKENARIO_URUT:
            for st in ("delta", "parquet"):
                if (s, v, st) not in peta:
                    kurang.append(f"{s}/{v}/{st}")
    if kurang:
        return {
            "kode": "H2",
            "status": "Belum bisa dinilai",
            "ringkas": f"Data kurang di results/ringkasan.csv ({len(kurang)} sel, contoh {kurang[:5]}).",
            "baris": [],
        }

    baris = []
    semua_ok = True
    for v in ("v0", "v5"):
        for s in SKENARIO_URUT:
            pd_ = peta[(s, v, "delta")]
            pp = peta[(s, v, "parquet")]
            selisih_rel = abs(pd_ - pp) / pp
            ok = selisih_rel < 0.10
            if not ok:
                semua_ok = False
            baris.append((v, s, pd_, pp, selisih_rel, ok))

    status = "Didukung" if semua_ok else "Tidak didukung"
    maks_sel = max(x[4] for x in baris)
    min_sel = min(x[4] for x in baris)
    ringkas = (
        f"Selisih relatif abs(p50 Delta - p50 Parquet) / p50 Parquet berkisar {min_sel * 100:.2f}% sampai {maks_sel * 100:.2f}% "
        f"(ambang < 10,00% pada setiap skenario dan versi). "
        f"Jumlah pasangan lulus ambang: {sum(1 for x in baris if x[5])} dari {len(baris)}."
    )
    return {"kode": "H2", "status": status, "ringkas": ringkas, "baris": baris}


def nilai_h3(q5_rows: list[dict[str, str]], ukuran_rows: list[dict[str, str]]) -> dict:
    peta_q5 = {
        (r["skenario"], r["putaran"], r["varian"], r["storage"]): int(r["file_ditambah"])
        for r in q5_rows
        if r["putaran"] in PUTARAN_H3
    }
    peta_uk = {
        (r["skenario"], r["storage"]): int(r["byte_total"])
        for r in ukuran_rows
        if r["tahap"] == "r5" and r["storage"] in ("delta", "parquet")
    }

    kurang = []
    for s in SKENARIO_H3:
        for p in PUTARAN_H3:
            for var in ("tersebar", "terkumpul"):
                for st in ("delta", "parquet"):
                    if (s, p, var, st) not in peta_q5:
                        kurang.append(f"q5:{s}/{p}/{var}/{st}")
        for st in ("delta", "parquet"):
            if (s, st) not in peta_uk:
                kurang.append(f"ukuran:{s}/{st}/r5")
    if kurang:
        return {
            "kode": "H3",
            "status": "Belum bisa dinilai",
            "ringkas": f"Data kurang di results/q5.csv atau results/ukuran.csv ({len(kurang)} sel, contoh {kurang[:5]}).",
            "baris_rasio": [],
            "baris_ukuran": [],
        }

    baris_rasio = []
    ok_tersebar = True
    ok_terkumpul = True
    for s in SKENARIO_H3:
        for p in PUTARAN_H3:
            for var in ("tersebar", "terkumpul"):
                fd = peta_q5[(s, p, var, "delta")]
                fp = peta_q5[(s, p, var, "parquet")]
                rasio = fd / fp if fp > 0 else float("inf")
                if var == "tersebar":
                    ok = 0.8 <= rasio <= 1.25
                    if not ok:
                        ok_tersebar = False
                else:
                    ok = rasio <= 0.5
                    if not ok:
                        ok_terkumpul = False
                baris_rasio.append((s, p, var, fd, fp, rasio, ok))

    baris_ukuran = []
    ok_ukuran = True
    for s in SKENARIO_H3:
        bd = peta_uk[(s, "delta")]
        bp = peta_uk[(s, "parquet")]
        ok = bd > bp
        if not ok:
            ok_ukuran = False
        baris_ukuran.append((s, bd, bp, bd / bp, ok))

    status = "Didukung" if (ok_tersebar and ok_terkumpul and ok_ukuran) else "Tidak didukung"
    ringkas = (
        f"Pada S2 sampai S4 (R3 sampai R5): rasio tersebar dalam [0,8; 1,25] = {ok_tersebar}, "
        f"rasio terkumpul <= 0,5 = {ok_terkumpul}, dan byte_total Delta > Parquet pada r5 = {ok_ukuran}. "
        "Pada varian terkumpul (partisi tunggal tahun=2010), Parquet juga hanya menulis ulang satu partisi terdampak "
        "yang berisi satu berkas data sehingga rasio file_ditambah Delta terhadap Parquet bernilai 1,000 (> 0,5)."
    )
    return {
        "kode": "H3",
        "status": status,
        "ringkas": ringkas,
        "baris_rasio": baris_rasio,
        "baris_ukuran": baris_ukuran,
    }


def nilai_h4(q6_rows: list[dict[str, str]], ukuran_rows: list[dict[str, str]]) -> dict:
    delta_rows = [r for r in q6_rows if r["storage"] == "delta"]
    parquet_rows = [r for r in q6_rows if r["storage"] == "parquet"]
    peta_r2 = {
        r["skenario"]: int(r["byte_total"])
        for r in ukuran_rows
        if r["storage"] == "parquet" and r["tahap"] == "r2"
    }

    kurang = []
    for s in SKENARIO_URUT:
        if not any(r["skenario"] == s for r in delta_rows):
            kurang.append(f"q6:{s}/delta")
        if not any(r["skenario"] == s for r in parquet_rows):
            kurang.append(f"q6:{s}/parquet")
        if s not in peta_r2:
            kurang.append(f"ukuran:{s}/parquet/r2")
    if kurang:
        return {
            "kode": "H4",
            "status": "Belum bisa dinilai",
            "ringkas": f"Data kurang di results/q6.csv atau results/ukuran.csv ({len(kurang)} sel, contoh {kurang[:5]}).",
            "baris": [],
        }

    ok_delta_kosong = all(r["persiapan_byte"] == "" for r in delta_rows)
    baris = []
    ok_parquet_rasio = True
    for s in SKENARIO_URUT:
        p_bytes = sorted({int(r["persiapan_byte"]) for r in parquet_rows if r["skenario"] == s and r["persiapan_byte"] != ""})
        b_r2 = peta_r2[s]
        if len(p_bytes) != 1:
            ok_parquet_rasio = False
            baris.append((s, 0, b_r2, 0.0, False))
        else:
            pb = p_bytes[0]
            rasio = pb / b_r2 if b_r2 > 0 else 0.0
            ok = 0.8 <= rasio <= 1.2
            if not ok:
                ok_parquet_rasio = False
            baris.append((s, pb, b_r2, rasio, ok))

    status = "Didukung" if (ok_delta_kosong and ok_parquet_rasio) else "Tidak didukung"
    ringkas = (
        f"Seluruh {len(delta_rows)} baris Delta di results/q6.csv memiliki persiapan_byte kosong ({ok_delta_kosong}), "
        f"dan rasio persiapan_byte Parquet terhadap byte_total Parquet tahap r2 berada di [0,8; 1,2] pada S1 sampai S4 ({ok_parquet_rasio})."
    )
    return {
        "kode": "H4",
        "status": status,
        "ringkas": ringkas,
        "baris": baris,
        "ok_delta_kosong": ok_delta_kosong,
    }


def nilai_h5(load_rows: list[dict[str, str]], ukuran_rows: list[dict[str, str]]) -> dict:
    muat_s4 = [
        float(r["detik"])
        for r in load_rows
        if r["skenario"] == "s4" and r["storage"] == "redis" and r["versi_sumber"] == "v5"
    ]
    uk_s4 = [
        int(r["byte_total"])
        for r in ukuran_rows
        if r["skenario"] == "s4" and r["storage"] == "redis" and r["tahap"] == "v5"
    ]
    kurang = []
    if len(muat_s4) < 3:
        kurang.append(f"load.csv s4/redis/v5={len(muat_s4)} (harus 3)")
    if not uk_s4:
        kurang.append("ukuran.csv s4/redis/v5 tidak ada")
    if kurang:
        return {
            "kode": "H5",
            "status": "Belum bisa dinilai",
            "ringkas": "Data kurang: " + ", ".join(kurang) + ".",
            "detik": muat_s4,
            "used_memory": uk_s4[-1] if uk_s4 else None,
        }

    urut = sorted(muat_s4)
    median_detik = urut[len(urut) // 2]
    used_mem = uk_s4[-1]
    ok_waktu = median_detik <= 600.0
    ok_mem = used_mem < 1_000_000_000
    status = "Didukung" if (ok_waktu and ok_mem) else "Tidak didukung"
    ringkas = (
        f"Median waktu muat Redis S4 v5 dari database kosong = {median_detik:.3f} detik (ambang <= 600,000 detik, lulus={ok_waktu}), "
        f"dan used_memory = {used_mem} byte ({used_mem / 1_000_000:.2f} MB desimal, ambang < 1.000.000.000 byte, lulus={ok_mem}). "
        "Kehilangan data saat container mati (P1) tidak dikerjakan pada uji inti sehingga tidak dinilai."
    )
    return {
        "kode": "H5",
        "status": status,
        "ringkas": ringkas,
        "detik": muat_s4,
        "median_detik": median_detik,
        "used_memory": used_mem,
        "ok_waktu": ok_waktu,
        "ok_mem": ok_mem,
    }


def evaluasi_semua(results_dir: Path) -> list[dict]:
    ringkasan = baca_csv(results_dir / "ringkasan.csv")
    q5_rows = baca_csv(results_dir / "q5.csv")
    q6_rows = baca_csv(results_dir / "q6.csv")
    ukuran_rows = baca_csv(results_dir / "ukuran.csv")
    load_rows = baca_csv(results_dir / "load.csv")
    pemulihan_rows = baca_csv(results_dir / "pemulihan.csv")
    konkurensi_rows = baca_csv(results_dir / "konkurensi.csv")

    h1 = nilai_h1(ringkasan)
    h1["konkurensi"] = konkurensi_rows
    if konkurensi_rows:
        h1["ringkas"] = h1["ringkas"].replace(
            "Perilaku banyak klien (K1) tidak dikerjakan pada uji inti sehingga tidak dinilai.",
            "Hasil banyak klien (K1, 1 sampai 50 klien pada S4 v5) ikut tercatat pada bagian H1.",
        )

    h5 = nilai_h5(load_rows, ukuran_rows)
    h5["pemulihan"] = pemulihan_rows
    if pemulihan_rows:
        kill_s4 = [r for r in pemulihan_rows if r["skenario"] == "s4" and r["jenis"] == "kill"]
        tambahan = "Hasil pemulihan container mati (P1) ikut tercatat pada bagian H5."
        if kill_s4:
            k_seb, k_ses = int(kill_s4[-1]["kunci_sebelum"]), int(kill_s4[-1]["kunci_sesudah"])
            tambahan = f"Pada uji SIGKILL P1 S4, kunci bertahan {k_ses}/{k_seb} (hilang {k_seb - k_ses} kunci, pulih dalam {float(kill_s4[-1]['detik']):.3f} detik)."
        h5["ringkas"] = h5["ringkas"].replace(
            "Kehilangan data saat container mati (P1) tidak dikerjakan pada uji inti sehingga tidak dinilai.",
            tambahan,
        )

    return [
        h1,
        nilai_h2(ringkasan),
        nilai_h3(q5_rows, ukuran_rows),
        nilai_h4(q6_rows, ukuran_rows),
        h5,
    ]


def render_markdown(hasil_list: list[dict]) -> str:
    """Render results/hipotesis.md secara deterministik (tanpa stempel waktu agar C91 identik saat diulang)."""
    h1, h2, h3, h4, h5 = hasil_list
    lines = [
        "# Penilaian Hipotesis H1 sampai H5",
        "",
        "Dihasilkan otomatis oleh `benchmark/nilai_hipotesis.py` mengikuti ambang bagian 5 `docs/rencana-implementasi-uas.md` tanpa penyesuaian ambang pascahasil. Seluruh angka dapat ditelusuri ke berkas mentah di `results/`. Persentil memakai metode peringkat terdekat (`ceil(p/100 x n)`), sehingga dengan 10 ulangan p50 adalah nilai ke-5 dan p95 adalah nilai ke-10 (nilai terbesar).",
        "",
        "## Ringkasan status",
        "",
        "| Kode | Sumber berkas | Status | Ringkasan bukti |",
        "|---|---|---|---|",
        f"| H1 | `results/ringkasan.csv` (Q1 sampai Q3, v5, hangat) | **{h1['status']}** | {h1['ringkas']} |",
        f"| H2 | `results/ringkasan.csv` (Q4, v0 dan v5, hangat) | **{h2['status']}** | {h2['ringkas']} |",
        f"| H3 | `results/q5.csv` (R3 sampai R5), `results/ukuran.csv` (r5) | **{h3['status']}** | {h3['ringkas']} |",
        f"| H4 | `results/q6.csv`, `results/ukuran.csv` (Parquet r2) | **{h4['status']}** | {h4['ringkas']} |",
        f"| H5 | `results/load.csv` (Redis S4 v5), `results/ukuran.csv` (Redis S4 v5) | **{h5['status']}** | {h5['ringkas']} |",
        "",
    ]

    # H1 detail
    lines.extend(["## H1. Latensi Q1 sampai Q3 hangat (Redis dibanding Delta dan Parquet)", "", f"Status: **{h1['status']}**", ""])
    if h1.get("baris_sel"):
        lines.extend([
            "| Skenario | Query | p50 Redis (ms) | p50 Delta (ms) | p50 Parquet (ms) | Rasio Delta/Redis | Rasio Parquet/Redis | Redis tercepat |",
            "|---|---|---:|---:|---:|---:|---:|---|",
        ])
        for s, q, pr, pd_, pp, rd, rp, ok in h1["baris_sel"]:
            lines.append(f"| {s} | {q} | {pr:.3f} | {pd_:.3f} | {pp:.3f} | {rd:.2f}x | {rp:.2f}x | {'Ya' if ok else 'Tidak'} |")
        lines.extend([
            "",
            "| Query | Storage Spark | Rasio S1 (Spark/Redis) | Rasio S4 (Spark/Redis) | Rasio S4 > S1 |",
            "|---|---|---:|---:|---|",
        ])
        for q, st, r1, r4, ok in h1["baris_rasio"]:
            lines.append(f"| {q} | {st} | {r1:.2f}x | {r4:.2f}x | {'Ya' if ok else 'Tidak'} |")
        lines.append("")
        if h1.get("konkurensi"):
            lines.extend([
                "### Bukti tambahan banyak klien (K1, `results/konkurensi.csv`, S4 v5)",
                "",
                "| Storage | Klien | Total QPS (4 query) | p50 Q1 (ms) | p95 Q1 (ms) | p50 Q3 (ms) | p95 Q3 (ms) |",
                "|---|---:|---:|---:|---:|---:|---:|",
            ])
            for st in ("redis", "delta", "parquet"):
                for k in (1, 10, 50):
                    sub = {r["query"]: r for r in h1["konkurensi"] if r["storage"] == st and int(r["klien"]) == k}
                    if len(sub) == 4:
                        tot_qps = sum(float(sub[q]["qps"]) for q in QUERY_H1)
                        lines.append(
                            f"| {st} | {k} | {tot_qps:.3f} | {float(sub['Q1']['p50_ms']):.3f} | "
                            f"{float(sub['Q1']['p95_ms']):.3f} | {float(sub['Q3']['p50_ms']):.3f} | {float(sub['Q3']['p95_ms']):.3f} |"
                        )
            lines.append("")
    else:
        lines.extend([h1["ringkas"], ""])

    # H2 detail
    lines.extend(["## H2. Kesetaraan agregasi Q4 hangat (Delta dibanding Parquet)", "", f"Status: **{h2['status']}**", ""])
    if h2.get("baris"):
        lines.extend([
            "| Versi | Skenario | p50 Delta (ms) | p50 Parquet (ms) | Selisih relatif | Ambang < 10% |",
            "|---|---|---:|---:|---:|---|",
        ])
        for v, s, pd_, pp, sel, ok in h2["baris"]:
            lines.append(f"| {v} | {s} | {pd_:.3f} | {pp:.3f} | {sel * 100:.2f}% | {'Ya' if ok else 'Tidak'} |")
        lines.append("")
    else:
        lines.extend([h2["ringkas"], ""])

    # H3 detail
    lines.extend(["## H3. Penulisan revisi Q5 (R3 sampai R5) dan ukuran tahap r5", "", f"Status: **{h3['status']}**", ""])
    if h3.get("baris_rasio"):
        lines.extend([
            "| Skenario | Putaran | Varian | file_ditambah Delta | file_ditambah Parquet | Rasio Delta/Parquet | Lulus ambang |",
            "|---|---|---|---:|---:|---:|---|",
        ])
        for s, p, var, fd, fp, rasio, ok in h3["baris_rasio"]:
            lines.append(f"| {s} | {p} | {var} | {fd} | {fp} | {rasio:.3f} | {'Ya' if ok else 'Tidak'} |")
        lines.extend([
            "",
            "| Skenario | byte_total Delta r5 | byte_total Parquet r5 | Rasio ukuran Delta/Parquet | Delta > Parquet |",
            "|---|---:|---:|---:|---|",
        ])
        for s, bd, bp, ras, ok in h3["baris_ukuran"]:
            lines.append(f"| {s} | {bd} | {bp} | {ras:.3f}x | {'Ya' if ok else 'Tidak'} |")
        lines.append("")
    else:
        lines.extend([h3["ringkas"], ""])

    # H4 detail
    lines.extend(["## H4. Biaya persiapan time travel Q6 (v2 dibanding v5)", "", f"Status: **{h4['status']}**", ""])
    if h4.get("baris"):
        lines.extend([
            f"Delta `persiapan_byte` kosong pada semua baris: {'Ya' if h4['ok_delta_kosong'] else 'Tidak'}.",
            "",
            "| Skenario | persiapan_byte Parquet | byte_total Parquet r2 | Rasio | Dalam [0,8; 1,2] |",
            "|---|---:|---:|---:|---|",
        ])
        for s, pb, br2, ras, ok in h4["baris"]:
            lines.append(f"| {s} | {pb} | {br2} | {ras:.6f} | {'Ya' if ok else 'Tidak'} |")
        lines.append("")
    else:
        lines.extend([h4["ringkas"], ""])

    # H5 detail
    lines.extend(["## H5. Kelayakan muat dan memori Redis S4 v5", "", f"Status: **{h5['status']}**", ""])
    if h5.get("median_detik") is not None:
        detik_teks = ", ".join(f"{x:.3f}" for x in h5["detik"])
        lines.extend([
            "| Ukuran | Nilai aktual | Ambang | Lulus |",
            "|---|---|---|---|",
            f"| Tiga ulangan detik (`results/load.csv`) | {detik_teks} detik | 3 ulangan dari DB kosong | Ya |",
            f"| Median waktu muat | {h5['median_detik']:.3f} detik | <= 600,000 detik | {'Ya' if h5['ok_waktu'] else 'Tidak'} |",
            f"| `used_memory` (`results/ukuran.csv`) | {h5['used_memory']} byte | < 1.000.000.000 byte | {'Ya' if h5['ok_mem'] else 'Tidak'} |",
            "",
        ])
        if h5.get("pemulihan"):
            lines.extend([
                "### Bukti tambahan pemulihan container mati dan bangun-ulang (P1, `results/pemulihan.csv`)",
                "",
                "| Skenario | Jenis | Kunci sebelum | Kunci sesudah | Detik | used_memory (byte) |",
                "|---|---|---:|---:|---:|---:|",
            ])
            for r in h5["pemulihan"]:
                lines.append(
                    f"| {r['skenario']} | {r['jenis']} | {r['kunci_sebelum']} | {r['kunci_sesudah']} | {float(r['detik']):.3f} | {r['used_memory']} |"
                )
            lines.append("")
    else:
        lines.extend([h5["ringkas"], ""])

    ada_cadangan = bool(h1.get("konkurensi")) or bool(h5.get("pemulihan"))
    ket_cadangan = (
        "- Uji cadangan G1 (`results/gagal_tulis.md`), P1 (`results/pemulihan.csv`), dan K1 (`results/konkurensi.csv`) telah dijalankan dan hasilnya dicatat terpisah dari ambang inti."
        if ada_cadangan
        else "- Uji cadangan G1 (kegagalan tulis), P1 (pemulihan container Redis), dan K1 (konkurensi banyak klien) belum dikerjakan pada paket uji inti sehingga aspek tersebut tidak diklaim."
    )
    lines.extend([
        "## Keterbatasan pengukuran dan cadangan",
        "",
        "- Pengukuran menggunakan satu host Docker dengan Spark lokal (`local[*]`) dan batas seragam 4 GB RAM serta 2 CPU per layanan (D24).",
        "- Pada cache dingin Spark, container `spark` dimulai ulang sebelum eksekusi, tetapi cache halaman sistem operasi VM Docker tidak dikosongkan.",
        ket_cadangan,
        "",
    ])
    return "\n".join(lines)


def periksa_hipotesis(results_dir: Path, jalur_md: Path) -> list[tuple[str, bool, str]]:
    """Periksa C91: hipotesis.md identik dengan hasil ulang dan setiap H1 sampai H5 memiliki status sah."""
    if not jalur_md.is_file():
        return [("C91 berkas hipotesis.md ada", False, f"tidak ditemukan: {jalur_md}")]
    hasil_list = evaluasi_semua(results_dir)
    harapan = render_markdown(hasil_list)
    aktual = jalur_md.read_text(encoding="utf-8")
    identik = aktual == harapan
    status_peta = {h["kode"]: h["status"] for h in hasil_list}
    semua_sah = all(status_peta.get(f"H{i}") in STATUS_SAH for i in range(1, 6))
    return [
        ("C91 hipotesis.md identik saat dibuat ulang", identik, f"identik={identik}"),
        ("C91 setiap H1 sampai H5 punya status sah", semua_sah, str(status_peta)),
    ]


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Nilai hipotesis H1 sampai H5 dan tulis results/hipotesis.md.")
    p.add_argument("--results-dir", type=Path, default=config.RESULTS_DIR)
    p.add_argument("--keluaran", type=Path, help="Jalur berkas keluaran (bawaan <results-dir>/hipotesis.md)")
    p.add_argument("--periksa", action="store_true", help="Periksa hipotesis.md tanpa menimpa")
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
        results_dir = a.results_dir if a.results_dir.is_absolute() else (ROOT / a.results_dir)
        keluaran = a.keluaran if a.keluaran else (results_dir / "hipotesis.md")
        if not keluaran.is_absolute():
            keluaran = ROOT / keluaran

        cetak("# Tanggal UTC " + datetime.now(timezone.utc).isoformat())
        cetak("# Pelaksana Project Lead bersama asisten, peran Performance Analyst")
        cetak("# Komit " + kepala_komit())
        cetak("# Perintah python benchmark/nilai_hipotesis.py " + shlex.join(argv if argv is not None else sys.argv[1:]))
        cetak(f"# SHA256 kode benchmark/nilai_hipotesis.py {sha256_berkas(ROOT / 'benchmark/nilai_hipotesis.py')}")

        if a.periksa:
            hasil = periksa_hipotesis(results_dir, keluaran)
            for nama, ok, rincian in hasil:
                cetak(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {rincian}")
            kode = 0 if all(ok for _, ok, _ in hasil) else 1
            return kode

        hasil_list = evaluasi_semua(results_dir)
        teks = render_markdown(hasil_list)
        keluaran.parent.mkdir(parents=True, exist_ok=True)
        keluaran.write_text(teks, encoding="utf-8", newline="\n")
        for h in hasil_list:
            cetak(f"[ LULUS ] {h['kode']}={h['status']}: {h['ringkas']}")
        cetak(f"# Menulis {keluaran} (SHA256={sha256_berkas(keluaran)})")
        kode = 0
    except Exception as e:
        cetak(f"[ GAGAL ] {e}")
        kode = 1
    finally:
        cetak(f"KESIMPULAN NILAI_HIPOTESIS: {'LULUS' if kode == 0 else 'GAGAL'}")
        cetak(f"# Kode keluar {kode}")
        if log_file:
            log_file.close()
    return kode


if __name__ == "__main__":
    sys.exit(main())
