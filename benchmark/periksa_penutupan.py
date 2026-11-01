#!/usr/bin/env python3
"""Pemeriksa penutupan UTS untuk Performance Analyst (hari 5).

Hanya MEMBACA. Tidak menulis berkas apa pun dan tidak memakai Spark.

Yang diperiksa:
1. results/ bersih: tidak ada berkas selain .gitkeep dan README.md (gate 9, D9).
2. Laporan round-trip docs/bukti/roundtrip_<storage>.md ada untuk delta, parquet, redis
   dan berkesimpulan LULUS (gate 6). Baris yang dicari sama dengan keluaran
   benchmark/cek_roundtrip.py: "- Kesimpulan: **LULUS**".
3. Log uji asap docs/bukti/uji_asap.log ada dan berkesimpulan LULUS (tugas hari 4).
   Baris yang dicari sama dengan keluaran benchmark/uji_asap.py: "KESIMPULAN uji asap: LULUS".

Jalankan dari akar repositori:
    python benchmark/periksa_penutupan.py

Kode keluar 0 kalau semua lulus, 1 kalau ada yang gagal.
"""
import os
import re
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

FOLDER_RESULTS = os.path.join(ROOT, "results")
FOLDER_BUKTI = os.path.join(ROOT, "docs", "bukti")
BERKAS_DIIZINKAN = {".gitkeep", "README.md"}
STORAGE = ("delta", "parquet", "redis")
POLA_KESIMPULAN = re.compile(r"Kesimpulan:\s*\*\*(LULUS|GAGAL)\*\*")
POLA_UJI_ASAP = re.compile(r"KESIMPULAN uji asap:\s*(LULUS|GAGAL)")


def periksa_results():
    """Kembalikan (lulus, keterangan). Semua isi results/ (rekursif) selain berkas yang diizinkan dianggap pelanggaran."""
    if not os.path.isdir(FOLDER_RESULTS):
        return True, "folder results/ tidak ada (dianggap bersih)"
    pelanggar = []
    for akar, _, berkas in os.walk(FOLDER_RESULTS):
        for nama in berkas:
            if nama not in BERKAS_DIIZINKAN:
                pelanggar.append(os.path.relpath(os.path.join(akar, nama), ROOT))
    if pelanggar:
        return False, f"{len(pelanggar)} berkas terlarang: {sorted(pelanggar)[:5]}"
    return True, "hanya berisi .gitkeep atau README.md"


def _periksa_berkas(jalur, pola):
    if not os.path.isfile(jalur):
        return False, f"tidak ada: {os.path.relpath(jalur, ROOT)}"
    with open(jalur, encoding="utf-8") as f:
        cocok = pola.search(f.read())
    if not cocok:
        return False, "baris kesimpulan tidak ditemukan"
    if cocok.group(1) != "LULUS":
        return False, "kesimpulan GAGAL"
    return True, "kesimpulan LULUS"


def periksa_laporan(storage):
    return _periksa_berkas(os.path.join(FOLDER_BUKTI, f"roundtrip_{storage}.md"), POLA_KESIMPULAN)


def periksa_uji_asap():
    return _periksa_berkas(os.path.join(FOLDER_BUKTI, "uji_asap.log"), POLA_UJI_ASAP)


def main():
    hasil = [("results/ bersih dari angka kinerja resmi", *periksa_results())]
    for s in STORAGE:
        hasil.append((f"Laporan round-trip {s}", *periksa_laporan(s)))
    hasil.append(("Log uji asap", *periksa_uji_asap()))

    print("=" * 70)
    for nama, ok, ket in hasil:
        print(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}")
        print(f"           {ket}")
    print("=" * 70)
    lulus = all(ok for _, ok, _ in hasil)
    print(f"KESIMPULAN penutupan UTS (bagian Performance Analyst): {'LULUS' if lulus else 'GAGAL'}")
    return 0 if lulus else 1


if __name__ == "__main__":
    sys.exit(main())
