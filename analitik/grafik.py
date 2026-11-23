"""Pembuat grafik statis PNG A1 sampai B4 dari results/analitik/*.csv (T5, Performance Analyst).

Jalankan dari akar repositori:
    python analitik/grafik.py [--versi v0|v5|otomatis]

Hanya membaca berkas CSV di results/analitik/ dan menulis PNG ke results/analitik/grafik/.
"""
import argparse
from collections import defaultdict
import csv
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common import config


def baca_csv(jalur: Path) -> list[dict]:
    if not jalur.is_file():
        return []
    with jalur.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def pilih_versi(rows: list[dict], preferensi: str) -> str:
    versi_ada = sorted({r["versi"] for r in rows if "versi" in r})
    if not versi_ada:
        return ""
    if preferensi != "otomatis":
        return preferensi if preferensi in versi_ada else ""
    return "v5" if "v5" in versi_ada else versi_ada[0]


def buat_semua_grafik(dir_csv: Path, dir_out: Path, preferensi_versi: str = "otomatis") -> list[Path]:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    dir_out.mkdir(parents=True, exist_ok=True)
    dibuat = []

    # A1: Tren kejadian per tahun (baris asli)
    rows = baca_csv(dir_csv / "a1.csv")
    if rows:
        v_list = sorted({r["versi"] for r in rows})
        fig, ax1 = plt.subplots(figsize=(9, 4.5))
        seri = {}
        for v in v_list:
            per_th = defaultdict(int)
            for r in rows:
                if r["versi"] == v:
                    per_th[int(r["tahun"])] += int(r["jumlah"])
            xs = sorted(per_th)
            ys = [per_th[x] for x in xs]
            seri[v] = (xs, ys)
            if v == "v0":
                ax1.plot(
                    xs,
                    ys,
                    color="#1f77b4",
                    linestyle="-",
                    linewidth=3.2,
                    marker="o",
                    markersize=7.5,
                    alpha=0.85,
                    zorder=2,
                    label=f"Kejadian ({v})",
                )
            elif v == "v5":
                ax1.plot(
                    xs,
                    ys,
                    color="#ff7f0e",
                    linestyle="--",
                    linewidth=2.0,
                    marker="x",
                    markersize=6.5,
                    zorder=3,
                    label=f"Kejadian ({v})",
                )
            else:
                ax1.plot(xs, ys, marker="o", label=f"Kejadian ({v})")
        berimpit = "v0" in seri and "v5" in seri and seri["v0"] == seri["v5"]
        judul_a1 = (
            "A1: Tren kejadian tercatat per tahun (baris asli S1, v0 dan v5 berimpit identik)"
            if berimpit
            else "A1: Tren kejadian tercatat per tahun (baris asli S1)"
        )
        ax1.set_title(judul_a1)
        ax1.set_xlabel("Tahun")
        ax1.set_ylabel("Jumlah kejadian")
        ax1.grid(True, alpha=0.3)
        ax1.legend()
        p = dir_out / "a1.png"
        fig.tight_layout()
        fig.savefig(p, dpi=150)
        plt.close(fig)
        dibuat.append(p)

    # A2: Sebaran bulanan (baris asli)
    rows = baca_csv(dir_csv / "a2.csv")
    v = pilih_versi(rows, preferensi_versi)
    if v:
        per_bln = defaultdict(int)
        for r in rows:
            if r["versi"] == v:
                per_bln[int(r["bulan"])] += int(r["jumlah"])
        xs = list(range(1, 13))
        ys = [per_bln[m] for m in xs]
        fig, ax = plt.subplots(figsize=(8, 4.2))
        ax.bar(xs, ys, color="#2b6cb0")
        ax.set_xticks(xs)
        ax.set_title(f"A2: Sebaran bulanan kejadian tercatat ({v}, baris asli S1)")
        ax.set_xlabel("Bulan")
        ax.set_ylabel("Jumlah kejadian")
        ax.grid(True, axis="y", alpha=0.3)
        p = dir_out / "a2.png"
        fig.tight_layout()
        fig.savefig(p, dpi=150)
        plt.close(fig)
        dibuat.append(p)

    # A3: 15 negara teratas (tanpa XX)
    rows = baca_csv(dir_csv / "a3.csv")
    v = pilih_versi(rows, preferensi_versi)
    if v:
        negara = [r for r in rows if r["versi"] == v and r["kode"] != "XX"]
        negara.sort(key=lambda r: (-int(r["jumlah"]), r["kode"]))
        top15 = negara[:15][::-1]
        fig, ax = plt.subplots(figsize=(8.5, 5))
        ax.barh([f"{r['kode']} - {r['negara']}" for r in top15], [int(r["jumlah"]) for r in top15], color="#2f855a")
        ax.set_title(f"A3: 15 negara dengan kejadian tercatat terbanyak ({v}, baris asli S1)")
        ax.set_xlabel("Jumlah kejadian")
        ax.grid(True, axis="x", alpha=0.3)
        p = dir_out / "a3.png"
        fig.tight_layout()
        fig.savefig(p, dpi=150)
        plt.close(fig)
        dibuat.append(p)

    # A4: 10 kejadian paling mematikan global
    rows = baca_csv(dir_csv / "a4.csv")
    v = pilih_versi(rows, preferensi_versi)
    if v:
        g10 = [r for r in rows if r["versi"] == v and r["lingkup"] == "global"]
        g10.sort(key=lambda r: int(r["peringkat"]))
        g10 = g10[:10][::-1]
        fig, ax = plt.subplots(figsize=(9, 4.8))
        labels = [f"#{r['peringkat']} ID {r['event_id']} ({r['kode']})" for r in g10]
        ax.barh(labels, [int(r["korban"]) for r in g10], color="#c53030")
        ax.set_title(f"A4: 10 kejadian dengan korban terbanyak global ({v}, baris asli S1)")
        ax.set_xlabel("Korban jiwa tercatat")
        ax.grid(True, axis="x", alpha=0.3)
        p = dir_out / "a4.png"
        fig.tight_layout()
        fig.savefig(p, dpi=150)
        plt.close(fig)
        dibuat.append(p)

    # A5: Komposisi pemicu (10 pemicu teratas)
    rows = baca_csv(dir_csv / "a5.csv")
    v = pilih_versi(rows, preferensi_versi)
    if v:
        per_p = defaultdict(int)
        for r in rows:
            if r["versi"] == v:
                per_p[r["pemicu"]] += int(r["jumlah"])
        top_p = sorted(per_p.items(), key=lambda x: (-x[1], x[0]))[:10][::-1]
        fig, ax = plt.subplots(figsize=(8.5, 4.5))
        ax.barh([x[0] for x in top_p], [x[1] for x in top_p], color="#b7791f")
        ax.set_title(f"A5: 10 pemicu kejadian terbanyak ({v}, baris asli S1)")
        ax.set_xlabel("Jumlah kejadian")
        ax.grid(True, axis="x", alpha=0.3)
        p = dir_out / "a5.png"
        fig.tight_layout()
        fig.savefig(p, dpi=150)
        plt.close(fig)
        dibuat.append(p)

    # B1: Rata-rata korban per pemicu (dihitung berbobot dari total_korban / terisi)
    rows = baca_csv(dir_csv / "b1.csv")
    v = pilih_versi(rows, preferensi_versi)
    if v:
        tot_k = defaultdict(int)
        tot_t = defaultdict(int)
        for r in rows:
            if r["versi"] == v:
                tot_k[r["pemicu"]] += int(r["total_korban"])
                tot_t[r["pemicu"]] += int(r["terisi"])
        item_b1 = [(pm, tot_k[pm] / tot_t[pm]) for pm in tot_t if tot_t[pm] >= 20]
        item_b1.sort(key=lambda x: (-x[1], x[0]))
        item_b1 = item_b1[:10][::-1]
        fig, ax = plt.subplots(figsize=(8.5, 4.5))
        ax.barh([x[0] for x in item_b1], [x[1] for x in item_b1], color="#805ad5")
        ax.set_title(f"B1: Rata-rata korban per pemicu (terisi >= 20, {v}, baris asli S1)")
        ax.set_xlabel("Rata-rata korban (penyebut baris korban terisi)")
        ax.grid(True, axis="x", alpha=0.3)
        p = dir_out / "b1.png"
        fig.tight_layout()
        fig.savefig(p, dpi=150)
        plt.close(fig)
        dibuat.append(p)

    # B2: Kejadian dan jumlah sumber berbeda per tahun 2007 sampai 2017
    rows = baca_csv(dir_csv / "b2.csv")
    v = pilih_versi(rows, preferensi_versi)
    if v:
        sub = sorted([r for r in rows if r["versi"] == v], key=lambda r: int(r["tahun"]))
        th = [int(r["tahun"]) for r in sub]
        jml = [int(r["jumlah"]) for r in sub]
        smb = [int(r["sumber"]) for r in sub]
        fig, ax1 = plt.subplots(figsize=(8.5, 4.5))
        ax1.bar(th, jml, color="#63b3ed", alpha=0.7, label="Jumlah kejadian")
        ax1.set_xlabel("Tahun")
        ax1.set_ylabel("Jumlah kejadian", color="#2b6cb0")
        ax2 = ax1.twinx()
        ax2.plot(th, smb, color="#c53030", marker="o", linewidth=2, label="Sumber berbeda")
        ax2.set_ylabel("Jumlah sumber berbeda", color="#c53030")
        ax1.set_title(f"B2: Kejadian tercatat dan cakupan sumber pelaporan 2007-2017 ({v})")
        p = dir_out / "b2.png"
        fig.tight_layout()
        fig.savefig(p, dpi=150)
        plt.close(fig)
        dibuat.append(p)

    # B3: Perbandingan v0 dan v5 (dibuat saat b3.csv tersedia pada T5 v5)
    rows = baca_csv(dir_csv / "b3.csv")
    if rows:
        sub = [r for r in rows if r["ukuran"] != "baris_berubah"]
        labels = [r["ukuran"] for r in sub]
        v0_vals = [int(r["nilai_v0"]) for r in sub]
        v5_vals = [int(r["nilai_v5"]) for r in sub]
        xs = list(range(len(labels)))
        w = 0.38
        fig, ax = plt.subplots(figsize=(9, 4.5))
        ax.bar([x - w / 2 for x in xs], v0_vals, width=w, label="v0", color="#718096")
        ax.bar([x + w / 2 for x in xs], v5_vals, width=w, label="v5", color="#2b6cb0")
        ax.set_xticks(xs)
        ax.set_xticklabels(labels, rotation=15)
        ax.set_title("B3: Perbandingan ringkasan katalog v0 dan v5 (baris asli S1)")
        ax.set_ylabel("Nilai")
        ax.legend()
        ax.grid(True, axis="y", alpha=0.3)
        p = dir_out / "b3.png"
        fig.tight_layout()
        fig.savefig(p, dpi=150)
        plt.close(fig)
        dibuat.append(p)

    # B4: Proporsi akurasi exact dan >= 25 km pada 15 negara teratas
    rows = baca_csv(dir_csv / "b4.csv")
    v = pilih_versi(rows, preferensi_versi)
    if v:
        sub = [r for r in rows if r["versi"] == v and r["kode"] != "XX"]
        sub.sort(key=lambda r: (-int(r["jumlah"]), r["kode"]))
        top15 = sub[:15][::-1]
        ys = list(range(len(top15)))
        h = 0.38
        fig, ax = plt.subplots(figsize=(8.5, 5.2))
        ax.barh([y + h / 2 for y in ys], [float(r["proporsi_exact"]) for r in top15], height=h, label="exact", color="#2f855a")
        ax.barh([y - h / 2 for y in ys], [float(r["proporsi_25km_lebih"]) for r in top15], height=h, label=">= 25 km", color="#dd6b20")
        ax.set_yticks(ys)
        ax.set_yticklabels([r["kode"] for r in top15])
        ax.set_xlim(0, 1)
        ax.set_title(f"B4: Proporsi ketelitian lokasi pada 15 negara teratas ({v}, baris asli S1)")
        ax.set_xlabel("Proporsi terhadap jumlah kejadian negara")
        ax.legend()
        ax.grid(True, axis="x", alpha=0.3)
        p = dir_out / "b4.png"
        fig.tight_layout()
        fig.savefig(p, dpi=150)
        plt.close(fig)
        dibuat.append(p)

    return dibuat


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Buat grafik statis PNG A1 sampai B4 dari results/analitik/*.csv.")
    p.add_argument("--dir-csv", type=Path, default=config.RESULTS_DIR / "analitik")
    p.add_argument("--dir-out", type=Path, default=config.RESULTS_DIR / "analitik" / "grafik")
    p.add_argument("--versi", choices=["v0", "v5", "otomatis"], default="otomatis")
    a = p.parse_args(argv)

    dibuat = buat_semua_grafik(a.dir_csv, a.dir_out, preferensi_versi=a.versi)
    for berkas in dibuat:
        print(f"[ LULUS ] Grafik ditulis: {berkas}")
    print(f"KESIMPULAN grafik: {'LULUS' if dibuat else 'GAGAL'} ({len(dibuat)} PNG)")
    return 0 if dibuat else 1


if __name__ == "__main__":
    sys.exit(main())
