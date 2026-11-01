#!/usr/bin/env python3
"""Uji negatif nyata untuk pembanding (Performance Analyst, dipindahkan dari plan/reserve oleh Project Lead, D20 dan D26).

Mengambil satu ekspor yang benar, merusaknya dengan beberapa cara di folder sementara,
lalu memastikan cek_roundtrip menyatakan GAGAL untuk setiap kerusakan. Ekspor asli tidak diubah.
Kode keluar 0 hanya bila semua salinan rusak GAGAL dan salinan utuh LULUS.

Contoh: python benchmark/uji_negatif.py --ekspor exports/delta
"""
import argparse
import csv
import os
import sys
import tempfile

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from benchmark import cek_roundtrip as cek  # noqa: E402
from common.kolom import KOLOM_ASLI  # noqa: E402

SUMBER_BAWAAN = os.path.join(ROOT, "data", "raw", "Global_Landslide_Catalog_Export_rows.csv")


def baca(jalur):
    header, baris, _ = cek.baca_csv(jalur)
    return header, [[r[k] for k in header] for r in baris]


def idx(header, nama):
    return header.index(nama)


def baris_kosong(header, isi, kolom):
    """Indeks baris pertama yang selnya benar-benar kosong, supaya perubahan kosong menjadi teks bermakna."""
    return next(i for i, r in enumerate(isi) if r[idx(header, kolom)] == "")


def kerusakan(header, isi):
    """Hasilkan (nama, header, isi) untuk tiap kerusakan. Selalu menyalin data."""
    salin = lambda: [list(r) for r in isi]
    ml = next(i for i, r in enumerate(isi) if "\n" in r[idx(header, "event_description")])

    b = salin(); b[100][idx(header, "notes")] = "DIUBAH"
    yield "ubah_satu_sel", header, b

    yield "hapus_satu_baris", header, salin()[:-1]

    yield "tambah_kolom_tahun", header + ["tahun"], [r + ["2010"] for r in isi]

    i = idx(header, "event_time")
    yield "hapus_kolom_event_time", header[:i] + header[i + 1:], [r[:i] + r[i + 1:] for r in isi]

    b = salin(); b[ml][idx(header, "event_description")] = b[ml][idx(header, "event_description")].replace("\n", " ")
    yield "ratakan_sel_multiline", header, b

    b = salin(); b[baris_kosong(header, isi, "storm_name")][idx(header, "storm_name")] = " "
    yield "kosong_jadi_spasi", header, b

    b = salin(); b[baris_kosong(header, isi, "injury_count")][idx(header, "injury_count")] = "0"
    yield "kosong_jadi_nol", header, b

    yield "baris_ganda", header, salin() + [list(isi[3])]


def main():
    ap = argparse.ArgumentParser(description="Uji negatif cek_roundtrip pada salinan ekspor yang dirusak")
    ap.add_argument("--ekspor", required=True, help="ekspor yang benar (CSV atau folder part-*.csv)")
    ap.add_argument("--sumber", default=SUMBER_BAWAAN)
    args = ap.parse_args()

    sumber = cek.baca_csv(args.sumber)
    header, isi = baca(args.ekspor)
    assert sorted(header) == sorted(KOLOM_ASLI), "ekspor masukan harus berheader 31 kolom asli"
    semua_ok = True
    with tempfile.TemporaryDirectory() as tmp:
        def jalankan(nama, h, rows):
            jalur = os.path.join(tmp, nama + ".csv")
            with open(jalur, "w", encoding="utf-8", newline="") as f:
                w = csv.writer(f, lineterminator="\n")
                w.writerow(h)
                w.writerows(rows)
            hasil, _ = cek.kumpulkan_hasil(sumber, cek.baca_csv(jalur), cek.JUMLAH_RECORD_DIHARAPKAN, cek.MULTILINE_DIHARAPKAN)
            return [no for no, _, ok, _ in hasil if not ok]

        gagal = jalankan("utuh", header, isi)
        ok = not gagal
        semua_ok &= ok
        print(f"[ {'LULUS' if ok else 'SALAH'} ] salinan utuh dinyatakan LULUS (pemeriksaan gagal: {gagal or 'tidak ada'})")
        for nama, h, rows in kerusakan(header, isi):
            gagal = jalankan(nama, h, rows)
            ok = bool(gagal)
            semua_ok &= ok
            print(f"[ {'GAGAL, sesuai harapan' if ok else 'LOLOS, SALAH'} ] {nama}: pemeriksaan gagal {gagal or 'tidak ada'}")
    print("HASIL UJI NEGATIF: " + ("LULUS (semua kerusakan terdeteksi)" if semua_ok else "GAGAL (pembanding terlalu longgar)"))
    return 0 if semua_ok else 1


if __name__ == "__main__":
    sys.exit(main())
