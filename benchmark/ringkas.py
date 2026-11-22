#!/usr/bin/env python3
"""Buat results/ringkasan.csv dari berkas mentah (Performance Analyst, kartu H).

Masukan : results/q1_q3.csv, results/q4.csv, results/q6.csv (yang ada saja).
Keluaran: results/ringkasan.csv dengan kolom skenario,storage,query,versi,cache,n,p50_ms,p95_ms.

Aturan (rencana-implementasi-uas bagian 2.4 dan 4):
- Persentil metode peringkat terdekat (benchmark/umum.py: persentil). Dengan 10 ulangan p95 adalah nilai terbesar.
- Baris cache=pemanasan tidak ikut. Baris hangat, dingin, dan startup diringkas terpisah.
- Q1 sampai Q3 diukur pada v5 (bagian 3, kartu Q1 sampai Q3), jadi kolom versi diisi v5.
- Berkas dibuat ulang seluruhnya dan urutannya tetap, supaya dua kali jalan memberi isi identik (cek C91).
- Tidak ada angka yang diubah atau dibuang. Nilai ms yang bukan angka positif menghentikan skrip.

Jalankan dari akar repositori:
    python benchmark/ringkas.py
    python benchmark/ringkas.py --results /jalur/folder/uji

Hasil benar: tercetak jumlah berkas dibaca dan baris ringkasan, KESIMPULAN: LULUS, kode keluar 0.
Peringatan (bukan kegagalan) muncul bila jumlah ulangan hangat tidak 10 atau dingin tidak 3.
"""
import argparse
import math
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from benchmark.catat import baca_baris, direktori_results, tulis_ulang  # noqa: E402
from benchmark.umum import persentil  # noqa: E402

VERSI_Q1_Q3 = "v5"
CACHE_DIRINGKAS = ("hangat", "dingin", "startup")
ULANGAN_DIHARAPKAN = {"hangat": 10, "dingin": 3}  # aturan pengukuran bagian 4


def _ms(baris: dict, berkas: str) -> float:
    try:
        nilai = float(baris["ms"])
    except ValueError:
        raise ValueError(f"{berkas}: ms bukan angka pada baris {baris}") from None
    if math.isnan(nilai) or math.isinf(nilai) or nilai <= 0:
        raise ValueError(f"{berkas}: ms harus angka positif terhingga, didapat {baris['ms']!r}")
    return nilai


def kumpulkan(direktori=None):
    """Kembalikan (kelompok, berkas_dibaca). kelompok: kunci -> daftar ms."""
    kelompok = {}
    dibaca = []
    sumber = (
        ("q1_q3.csv", lambda r: (r["skenario"], r["storage"], r["query"], VERSI_Q1_Q3, r["cache"])),
        ("q4.csv", lambda r: (r["skenario"], r["storage"], "Q4", r["versi"], r["cache"])),
        ("q6.csv", lambda r: (r["skenario"], r["storage"], "Q6", r["versi_dibaca"], r["cache"])),
    )
    for nama, kunci in sumber:
        try:
            baris = baca_baris(nama, direktori)
        except FileNotFoundError:
            continue
        dibaca.append(nama)
        for r in baris:
            if r["cache"] not in CACHE_DIRINGKAS:
                continue  # pemanasan tidak ikut persentil
            kelompok.setdefault(kunci(r), []).append(_ms(r, nama))
    return kelompok, dibaca


def ringkas(direktori=None):
    """Kembalikan (baris_ringkasan, peringatan, berkas_dibaca)."""
    kelompok, dibaca = kumpulkan(direktori)
    keluaran, peringatan = [], []
    for kunci in sorted(kelompok):
        skenario, storage, query, versi, cache = kunci
        data = kelompok[kunci]
        keluaran.append({"skenario": skenario, "storage": storage, "query": query, "versi": versi, "cache": cache,
                         "n": len(data), "p50_ms": persentil(data, 50), "p95_ms": persentil(data, 95)})
        harapan = ULANGAN_DIHARAPKAN.get(cache)
        if harapan is not None and len(data) != harapan:
            peringatan.append(f"{kunci}: n={len(data)}, diharapkan {harapan}")
    return keluaran, peringatan, dibaca


def main() -> int:
    p = argparse.ArgumentParser(description="Buat results/ringkasan.csv dari berkas mentah")
    p.add_argument("--results", help="Folder results alternatif (bawaan: folder results proyek)")
    a = p.parse_args()
    folder = a.results or direktori_results()
    try:
        keluaran, peringatan, dibaca = ringkas(folder)
    except ValueError as e:
        print(f"[ GAGAL ] {e}", file=sys.stderr)
        return 1
    if not dibaca:
        print(f"[ GAGAL ] Tidak ada berkas mentah (q1_q3.csv, q4.csv, q6.csv) di {folder}", file=sys.stderr)
        return 1
    jalur = tulis_ulang("ringkasan.csv", keluaran, folder)
    print(f"[*] Berkas dibaca : {', '.join(dibaca)}")
    print(f"[*] Baris ringkasan: {len(keluaran)} ditulis ke {jalur}")
    for w in peringatan:
        print(f"[ PERINGATAN ] {w}")
    print("KESIMPULAN ringkasan: LULUS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
