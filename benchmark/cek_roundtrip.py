#!/usr/bin/env python3
"""Pembanding round-trip: CSV sumber lawan CSV hasil ekspor satu storage.

Spesifikasi ada di docs/kontrak-roundtrip.md. Pembaca CSV memakai pustaka standar Python,
bukan Spark (D13). Pembanding ini sengaja ketat: kolom hilang, kolom ekstra, baris kosong,
atau jumlah multiline yang salah semuanya GAGAL.

Contoh:
    python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv \
        --ekspor exports/delta --nama delta
"""

import argparse
import csv
import glob
import hashlib
import os
import sys
from collections import Counter
from datetime import datetime

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from common.kolom import JUMLAH_RECORD_DIHARAPKAN, KOLOM_ASLI  # noqa: E402

PEMISAH_HASH = "\x1f"
MULTILINE_DIHARAPKAN = 7
MAKS_CONTOH = 5

csv.field_size_limit(10 * 1024 * 1024)


class GalatRoundtrip(Exception):
    """Masukan tidak bisa dibaca sama sekali (berkas hilang, part kosong, bukan UTF-8)."""


def temukan_berkas(jalur):
    if os.path.isdir(jalur):
        berkas = sorted(glob.glob(os.path.join(jalur, "part-*.csv")))
        if not berkas:
            raise GalatRoundtrip(f"Tidak ada part-*.csv di folder: {jalur}")
        return berkas
    if os.path.isfile(jalur):
        return [jalur]
    raise GalatRoundtrip(f"Jalur tidak ditemukan: {jalur}")


def baca_csv(jalur):
    """Baca satu berkas CSV atau folder part-*.csv.

    Mengembalikan (header, baris, temuan). `baris` berisi dict kolom->nilai sesuai header berkas.
    `temuan` berisi masalah struktur yang membuat pemeriksaan 0 GAGAL. Baris bermasalah tidak masuk `baris`.
    """
    header = None
    baris = []
    temuan = []
    for berkas in temukan_berkas(jalur):
        nama = os.path.basename(berkas)
        try:
            with open(berkas, mode="r", encoding="utf-8", newline="") as f:
                pembaca = csv.reader(f)
                header_berkas = next(pembaca, None)
                if header_berkas is None:
                    raise GalatRoundtrip(f"Berkas kosong, tidak ada header: {berkas}")
                if header is None:
                    header = header_berkas
                elif header_berkas != header:
                    temuan.append(f"Header {nama} berbeda dari part pertama")
                for rec in pembaca:
                    if not rec:
                        temuan.append(f"Baris kosong di {nama} baris fisik {pembaca.line_num}")
                        continue
                    if len(rec) != len(header_berkas):
                        temuan.append(
                            f"Jumlah kolom salah di {nama} baris fisik {pembaca.line_num}: "
                            f"{len(rec)} dari {len(header_berkas)}"
                        )
                        continue
                    baris.append(dict(zip(header_berkas, rec)))
        except UnicodeDecodeError as e:
            raise GalatRoundtrip(f"Bukan UTF-8 yang sah: {berkas} ({e})")
    return header, baris, temuan


def periksa_header(header, sisi):
    """Header harus berisi tepat 31 kolom asli. Urutan boleh berbeda."""
    masalah = []
    if len(header) != len(set(header)):
        ganda = sorted(k for k, n in Counter(header).items() if n > 1)
        masalah.append(f"{sisi}: nama kolom ganda {ganda}")
    hilang = [k for k in KOLOM_ASLI if k not in header]
    ekstra = [k for k in header if k not in KOLOM_ASLI]
    if hilang:
        masalah.append(f"{sisi}: kolom hilang {hilang}")
    if ekstra:
        masalah.append(f"{sisi}: kolom ekstra atau nama salah {ekstra}")
    return masalah


def hitung_hash_record(row_dict):
    """SHA-256 dari 31 nilai urut KOLOM_ASLI yang digabung dengan pemisah \\x1f."""
    nilai = [row_dict.get(kolom, "") for kolom in KOLOM_ASLI]
    return hashlib.sha256(PEMISAH_HASH.join(nilai).encode("utf-8")).hexdigest()


def normalisasi_record(row_dict, header_file=None):
    """Urutkan ke KOLOM_ASLI. Kolom yang tidak ada diisi kosong (header sudah dicek terpisah)."""
    return {kolom: row_dict.get(kolom, "") for kolom in KOLOM_ASLI}


def ada_baris_baru(rec):
    return any("\n" in v or "\r" in v for v in rec.values())


def kolom_berbeda(a, b):
    return [k for k in KOLOM_ASLI if a.get(k, "") != b.get(k, "")]


def indeks_per_id(baris):
    """event_id -> daftar record ternormalisasi (lebih dari satu bila ada id ganda)."""
    indeks = {}
    for r in baris:
        n = normalisasi_record(r)
        indeks.setdefault(n["event_id"], []).append(n)
    return indeks


def kumpulkan_hasil(sumber, ekspor, jumlah_diharapkan, multiline_diharapkan):
    """Jalankan 7 pemeriksaan. Mengembalikan (daftar hasil, contoh selisih)."""
    header_s, baris_s, temuan_s = sumber
    header_e, baris_e, temuan_e = ekspor
    hasil = []
    contoh = []

    # Pemeriksaan 0: struktur berkas (syarat membaca di kontrak). Header tepat 31 kolom asli.
    masalah = (
        periksa_header(header_s, "sumber")
        + periksa_header(header_e, "ekspor")
        + [f"sumber: {t}" for t in temuan_s]
        + [f"ekspor: {t}" for t in temuan_e]
    )
    ket0 = "Header tepat 31 kolom asli, setiap part sama, tidak ada baris kosong atau kolom salah"
    if masalah:
        ket0 = ". ".join(masalah[:MAKS_CONTOH]) + (f" (+{len(masalah) - MAKS_CONTOH} lagi)" if len(masalah) > MAKS_CONTOH else "")
    hasil.append(("0", "Struktur berkas dan header 31 kolom asli", not masalah, ket0))

    ind_s = indeks_per_id(baris_s)
    ind_e = indeks_per_id(baris_e)
    n_s, n_e = len(baris_s), len(baris_e)

    # 1
    hasil.append(("1", "Jumlah record sumber sama dengan angka acuan", n_s == jumlah_diharapkan,
                  f"Diharapkan {jumlah_diharapkan}, didapat {n_s}"))
    # 2
    hasil.append(("2", "Jumlah record ekspor sama dengan sumber", n_e == n_s, f"Sumber {n_s}, ekspor {n_e}"))

    # 3
    id_s, id_e = set(ind_s), set(ind_e)
    hilang, ekstra = sorted(id_s - id_e), sorted(id_e - id_s)
    ket3 = "Himpunan identik" if not hilang and not ekstra else (
        f"Hilang di ekspor {len(hilang)} (contoh {hilang[:MAKS_CONTOH]}), "
        f"ekstra di ekspor {len(ekstra)} (contoh {ekstra[:MAKS_CONTOH]})"
    )
    hasil.append(("3", "Himpunan event_id sama", not hilang and not ekstra, ket3))

    # 4
    ganda_s = sorted(i for i, v in ind_s.items() if len(v) > 1)
    ganda_e = sorted(i for i, v in ind_e.items() if len(v) > 1)
    ket4 = "Tidak ada event_id ganda di kedua sisi" if not ganda_s and not ganda_e else (
        f"Sumber ganda {len(ganda_s)} (contoh {ganda_s[:MAKS_CONTOH]}), "
        f"ekspor ganda {len(ganda_e)} (contoh {ganda_e[:MAKS_CONTOH]})"
    )
    hasil.append(("4", "Tidak ada event_id ganda", not ganda_s and not ganda_e, ket4))

    # 5
    beda = []
    for i in sorted(id_s & id_e):
        hs = sorted(hitung_hash_record(r) for r in ind_s[i])
        he = sorted(hitung_hash_record(r) for r in ind_e[i])
        if hs != he:
            beda.append(i)
    ket5 = "Semua hash identik" if not beda else f"{len(beda)} record berbeda (contoh event_id {beda[:MAKS_CONTOH]})"
    hasil.append(("5", "SHA-256 per record sama", not beda, ket5))
    for i in beda[:MAKS_CONTOH]:
        kol = kolom_berbeda(ind_s[i][0], ind_e[i][0]) if i in ind_e else []
        contoh.append((i, kol))

    # 6
    ml_s = sorted(i for i, v in ind_s.items() if any(ada_baris_baru(r) for r in v))
    ml_e = sorted(i for i, v in ind_e.items() if any(ada_baris_baru(r) for r in v))
    jumlah_ok = len(ml_s) == multiline_diharapkan
    himpunan_ok = set(ml_s) == set(ml_e)
    hash_ml_ok = all(
        i in ind_e and sorted(hitung_hash_record(r) for r in ind_s[i]) == sorted(hitung_hash_record(r) for r in ind_e[i])
        for i in ml_s
    )
    ket6 = (
        f"Sumber {len(ml_s)} record (diharapkan {multiline_diharapkan}), ekspor {len(ml_e)}, "
        f"himpunan {'sama' if himpunan_ok else 'berbeda'}, hash {'cocok' if hash_ml_ok else 'tidak cocok'}"
    )
    hasil.append(("6", "Record dengan baris baru di dalam sel sama", jumlah_ok and himpunan_ok and hash_ml_ok, ket6))

    # 7 (tanpa strip: spasi bukan kosong)
    kosong_s = {k: sum(1 for r in baris_s if r.get(k, "") == "") for k in KOLOM_ASLI}
    kosong_e = {k: sum(1 for r in baris_e if r.get(k, "") == "") for k in KOLOM_ASLI}
    sel = [(k, kosong_s[k], kosong_e[k]) for k in KOLOM_ASLI if kosong_s[k] != kosong_e[k]]
    ket7 = "Jumlah nilai kosong per kolom identik" if not sel else "Beda pada kolom: " + ", ".join(
        f"{k} (sumber {a}, ekspor {b})" for k, a, b in sel
    )
    hasil.append(("7", "Jumlah nilai kosong per kolom sama", not sel, ket7))

    return hasil, contoh


def tulis_laporan(jalur, nama, sumber_path, ekspor_path, hasil, contoh, lulus):
    folder = os.path.dirname(os.path.abspath(jalur))
    os.makedirs(folder, exist_ok=True)
    with open(jalur, "w", encoding="utf-8", newline="\n") as f:
        f.write(f"# Laporan round-trip: {nama}\n\n")
        f.write(f"- Waktu: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"- Sumber: `{sumber_path}`\n")
        f.write(f"- Ekspor: `{ekspor_path}`\n")
        f.write(f"- Kesimpulan: **{'LULUS' if lulus else 'GAGAL'}**\n\n")
        f.write("| No | Pemeriksaan | Hasil | Keterangan |\n|---|---|---|---|\n")
        for no, desc, ok, ket in hasil:
            f.write(f"| {no} | {desc} | {'LULUS' if ok else 'GAGAL'} | {ket.replace('|', '/')} |\n")
        if contoh:
            f.write("\n## Contoh selisih hash\n\n| event_id | Kolom yang berbeda |\n|---|---|\n")
            for i, kol in contoh:
                f.write(f"| {i} | {', '.join(kol) if kol else '(tidak ada di ekspor)'} |\n")


def jalankan_cek(sumber_path, ekspor_path, nama_storage, jumlah_diharapkan=JUMLAH_RECORD_DIHARAPKAN,
                 multiline_diharapkan=MULTILINE_DIHARAPKAN, laporan=None):
    """Kembalikan 0 bila semua pemeriksaan lulus, 1 bila ada yang gagal.

    `laporan` None berarti tidak menulis berkas laporan (dipakai uji unit).
    Masukan yang tidak terbaca melempar GalatRoundtrip.
    """
    print(f"[*] Round-trip {nama_storage}")
    print(f"    Sumber : {sumber_path}")
    print(f"    Ekspor : {ekspor_path}")
    sumber = baca_csv(sumber_path)
    ekspor = baca_csv(ekspor_path)
    hasil, contoh = kumpulkan_hasil(sumber, ekspor, jumlah_diharapkan, multiline_diharapkan)
    lulus = all(ok for _, _, ok, _ in hasil)

    print("=" * 70)
    for no, desc, ok, ket in hasil:
        print(f"[ {'LULUS' if ok else 'GAGAL'} ] {no}. {desc}")
        print(f"           {ket}")
    for i, kol in contoh:
        print(f"           contoh selisih event_id {i}: kolom {kol}")
    print("=" * 70)
    print(f"KESIMPULAN {nama_storage}: {'LULUS' if lulus else 'GAGAL'}")

    if laporan:
        tulis_laporan(laporan, nama_storage, sumber_path, ekspor_path, hasil, contoh, lulus)
        print(f"[*] Laporan: {laporan}")
    return 0 if lulus else 1


def jalur_laporan(laporan, nama):
    if not laporan:
        return os.path.join(ROOT, "docs", "bukti", f"roundtrip_{nama}.md")
    return laporan if os.path.isabs(laporan) else os.path.join(ROOT, laporan)


def main():
    p = argparse.ArgumentParser(description="Pembanding round-trip CSV sumber lawan ekspor storage")
    p.add_argument("--sumber", required=True, help="CSV asli")
    p.add_argument("--ekspor", required=True, help="Satu CSV atau folder berisi part-*.csv")
    p.add_argument("--nama", required=True, help="Nama storage untuk laporan (delta, parquet, redis)")
    p.add_argument("--laporan", help="Jalur laporan markdown. Relatif dihitung dari akar repo. Bawaan docs/bukti/roundtrip_<nama>.md")
    p.add_argument("--jumlah-diharapkan", type=int, default=JUMLAH_RECORD_DIHARAPKAN)
    p.add_argument("--multiline-diharapkan", type=int, default=MULTILINE_DIHARAPKAN)
    a = p.parse_args()
    try:
        kode = jalankan_cek(a.sumber, a.ekspor, a.nama, a.jumlah_diharapkan, a.multiline_diharapkan,
                            jalur_laporan(a.laporan, a.nama))
    except GalatRoundtrip as e:
        print(f"[ GAGAL ] Masukan tidak terbaca: {e}", file=sys.stderr)
        kode = 1
    sys.exit(kode)


if __name__ == "__main__":
    main()
