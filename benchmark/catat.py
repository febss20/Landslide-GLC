#!/usr/bin/env python3
"""Pencatat angka resmi UAS ke results/ (Performance Analyst, kartu T0 bagian PA).

Dipakai skrip muat (T3b, T3c, T6), skrip ukur (Q1 sampai Q6, U1), dan pembuat ringkasan.
Angka di results/ hanya boleh ditulis lewat modul ini, tidak diedit dengan tangan
(docs rencana-implementasi-uas bagian 2.4 dan 7: berkas buatan tangan dinilai Ditolak).

Aturan:
- Hanya berkas yang disebut bagian 2.4 yang boleh ditulis (menjaga pemeriksaan C98).
- Header ditulis sekali dengan urutan kolom SKEMA. Baris berkolom lain, atau berkas lama
  berheader lain, ditolak dengan ValueError. Tidak ada yang diperbaiki diam-diam.
- `waktu_utc` dan `catatan` boleh tidak diisi (otomatis). Kolom lain wajib ada.
  Nilai None ditulis sebagai sel kosong.
- Format: waktu UTC ISO 8601 (2026-11-20T10:15:00Z), bilangan pecahan 3 desimal bertitik,
  boolean true atau false, UTF-8, akhir baris LF.
- Folder tujuan: variabel lingkungan RESULTS_DIR, lalu `RESULTS_DIR` di common/config.py
  (konstanta kartu T0), lalu <akar repo>/results. Uji unit selalu memberi folder sementara.

Contoh pemakaian:
    from benchmark.catat import tambah_baris
    tambah_baris("q4.csv", {"skenario": "s1", "storage": "delta", "versi": "v0",
                            "cache": "hangat", "ulangan": 1, "ms": 812.4, "baris_hasil": 112})

Lihat skema:
    python benchmark/catat.py --skema
"""
import argparse
import csv
import math
import os
import re
import sys
from datetime import datetime, timezone

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

# Kolom persis seperti rencana-implementasi-uas bagian 2.4. Mengubahnya berarti mengubah kontrak (keputusan baru).
SKEMA = {
    "load.csv": ["waktu_utc", "skenario", "storage", "versi_sumber", "ulangan", "baris", "detik",
                 "baris_per_detik", "catatan"],
    "q1_q3.csv": ["waktu_utc", "skenario", "storage", "query", "parameter", "cache", "ulangan", "ms",
                  "baris_hasil"],
    "q4.csv": ["waktu_utc", "skenario", "storage", "versi", "cache", "ulangan", "ms", "baris_hasil"],
    "q5.csv": ["waktu_utc", "skenario", "storage", "putaran", "varian", "baris_koreksi", "baris_diperbarui",
               "file_ditambah", "file_dihapus", "detik"],
    "q6.csv": ["waktu_utc", "skenario", "storage", "versi_dibaca", "cache", "ulangan", "ms", "selisih_korban",
               "baris_berubah", "persiapan_detik", "persiapan_byte"],
    "ukuran.csv": ["waktu_utc", "skenario", "storage", "tahap", "byte_data", "byte_log", "byte_total",
                   "jumlah_file", "jumlah_kunci", "byte_csv_sumber", "rasio_csv"],
    "pemulihan.csv": ["waktu_utc", "skenario", "jenis", "kunci_sebelum", "kunci_sesudah", "detik",
                      "used_memory"],
    "konkurensi.csv": ["waktu_utc", "skenario", "storage", "query", "klien", "durasi_detik", "jumlah_query",
                       "qps", "p50_ms", "p95_ms"],
    "ringkasan.csv": ["skenario", "storage", "query", "versi", "cache", "n", "p50_ms", "p95_ms"],
}
SKEMA_DOCKER_STATS = ["waktu_utc", "sesi", "container", "cpu_persen", "mem_byte", "mem_batas_byte"]
POLA_DOCKER_STATS = re.compile(r"^docker_stats/[A-Za-z0-9_.\-]+\.csv$")

# Kolom yang boleh tidak diisi pemanggil.
OTOMATIS = {"waktu_utc", "catatan"}


def waktu_utc(sekarang=None) -> str:
    sekarang = sekarang or datetime.now(timezone.utc)
    return sekarang.strftime("%Y-%m-%dT%H:%M:%SZ")


def direktori_results() -> str:
    dari_env = os.getenv("RESULTS_DIR")
    if dari_env:
        return os.path.abspath(dari_env)
    try:
        from common import config  # konstanta RESULTS_DIR ditambah kartu T0 (Project Lead)
        nilai = getattr(config, "RESULTS_DIR", None)
    except ImportError:
        nilai = None
    if nilai:
        return nilai if os.path.isabs(nilai) else os.path.join(ROOT, nilai)
    return os.path.join(ROOT, "results")


def skema_untuk(nama: str) -> list:
    """Skema kolom untuk nama berkas. Nama di luar bagian 2.4 ditolak."""
    nama = nama.replace("\\", "/")
    if nama in SKEMA:
        return SKEMA[nama]
    if POLA_DOCKER_STATS.match(nama):
        return SKEMA_DOCKER_STATS
    raise ValueError(f"Berkas '{nama}' tidak termasuk bagian 2.4. Yang boleh: {sorted(SKEMA)} dan docker_stats/<sesi>.csv")


def _format(nilai) -> str:
    if nilai is None:
        return ""
    if isinstance(nilai, bool):
        return "true" if nilai else "false"
    if isinstance(nilai, float):
        if math.isnan(nilai) or math.isinf(nilai):
            raise ValueError(f"nilai tidak terhingga atau NaN tidak boleh dicatat: {nilai!r}")
        return f"{nilai:.3f}"
    return str(nilai)


def siapkan_baris(skema: list, baris: dict) -> list:
    asing = sorted(set(baris) - set(skema))
    hilang = sorted(set(skema) - set(baris) - OTOMATIS)
    if asing or hilang:
        raise ValueError(f"Kolom baris tidak sesuai skema. Kolom asing: {asing}. Kolom hilang: {hilang}")
    lengkap = dict(baris)
    if "waktu_utc" in skema:
        lengkap.setdefault("waktu_utc", waktu_utc())
    if "catatan" in skema:
        lengkap.setdefault("catatan", "")
    return [_format(lengkap[k]) for k in skema]


def _jalur(nama: str, direktori) -> str:
    return os.path.join(direktori or direktori_results(), *nama.replace("\\", "/").split("/"))


def _baca_header(jalur: str) -> list:
    with open(jalur, encoding="utf-8", newline="") as f:
        return next(csv.reader(f), [])


def tambah_baris(nama: str, baris: dict, direktori=None) -> str:
    """Tambahkan satu baris ke results/<nama>. Mengembalikan jalur berkas."""
    skema = skema_untuk(nama)
    nilai = siapkan_baris(skema, baris)
    jalur = _jalur(nama, direktori)
    os.makedirs(os.path.dirname(jalur), exist_ok=True)
    baru = not os.path.exists(jalur) or os.path.getsize(jalur) == 0
    if not baru:
        header = _baca_header(jalur)
        if header != skema:
            raise ValueError(f"Header {jalur} berbeda dari skema bagian 2.4: {header}")
    with open(jalur, "a", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        if baru:
            w.writerow(skema)
        w.writerow(nilai)
    return jalur


def tulis_ulang(nama: str, daftar_baris: list, direktori=None) -> str:
    """Tulis seluruh isi berkas dari awal (untuk berkas turunan seperti ringkasan.csv).

    Semua baris divalidasi lebih dulu, lalu berkas diganti sekaligus. Berkas lama tidak rusak bila ada baris salah.
    """
    skema = skema_untuk(nama)
    isi = [siapkan_baris(skema, b) for b in daftar_baris]
    jalur = _jalur(nama, direktori)
    os.makedirs(os.path.dirname(jalur), exist_ok=True)
    sementara = jalur + ".tmp"
    with open(sementara, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(skema)
        w.writerows(isi)
    os.replace(sementara, jalur)
    return jalur


def baca_baris(nama: str, direktori=None) -> list:
    """Baca berkas hasil sebagai daftar dict (semua nilai teks). FileNotFoundError bila belum ada."""
    skema = skema_untuk(nama)
    jalur = _jalur(nama, direktori)
    with open(jalur, encoding="utf-8", newline="") as f:
        pembaca = csv.reader(f)
        header = next(pembaca, [])
        if header != skema:
            raise ValueError(f"Header {jalur} berbeda dari skema bagian 2.4: {header}")
        return [dict(zip(header, r)) for r in pembaca]


def main() -> int:
    p = argparse.ArgumentParser(description="Pencatat hasil UAS. Dipakai sebagai modul, CLI hanya untuk melihat skema.")
    p.add_argument("--skema", action="store_true", help="Cetak berkas yang boleh ditulis dan kolomnya")
    p.add_argument("--folder", action="store_true", help="Cetak folder results yang dipakai")
    a = p.parse_args()
    if a.folder:
        print(direktori_results())
    if a.skema or not a.folder:
        for nama, kolom in SKEMA.items():
            print(f"{nama}: {','.join(kolom)}")
        print(f"docker_stats/<sesi>.csv: {','.join(SKEMA_DOCKER_STATS)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
