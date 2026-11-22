"""Pembantu bersama skrip benchmark UAS (Performance Analyst).

Isinya fungsi kecil yang dipakai lebih dari satu skrip: persentil, pelapor [ LULUS ] / [ GAGAL ],
penjaga jalur log, kepala log bukti, dan pengambil konstanta kartu T0 dan T1 yang belum tentu sudah digabung.
Modul ini tidak mengimpor pyspark dan redis, supaya bisa diuji tanpa Spark dan tanpa Docker.
"""
import importlib
import math
import os
import subprocess
from datetime import datetime, timezone

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

# Angka acuan S1. Sumber: docs/angka-acuan.md dan rencana-implementasi-uas Lampiran B (dihitung dari CSV mentah).
# Sebaiknya dipindah ke common/kolom.py oleh Project Lead agar satu sumber (lihat catatan serah terima).
KORBAN_TOTAL_S1 = 31061        # total fatality_count baris asli
KELOMPOK_Q4_S1 = 112           # kombinasi tahun x landslide_category
JUMLAH_PARTISI_TAHUN = 21      # nilai tahun berbeda (1988 sampai 2017)


class KonfigurasiBelumSiap(RuntimeError):
    """Konstanta atau fungsi dari kartu lain (T0 atau T1) belum ada di common/."""


def ambil(modul: str, *nama, kartu: str = "T0"):
    """Ambil konstanta atau fungsi dari modul common/. Pesan jelas bila kartu pemiliknya belum digabung."""
    m = importlib.import_module(modul)
    hilang = [n for n in nama if not hasattr(m, n)]
    if hilang:
        raise KonfigurasiBelumSiap(
            f"{modul} belum memuat {hilang}. Kartu {kartu} belum digabung ke branch ini. "
            f"Jangan ditulis ulang di skrip PA, tunggu atau minta pemilik kartu."
        )
    nilai = tuple(getattr(m, n) for n in nama)
    return nilai[0] if len(nilai) == 1 else nilai


def persentil(nilai, p) -> float:
    """Persentil metode peringkat terdekat: nilai ke ceil(p/100 x n) dari data terurut naik.

    Dengan 10 ulangan: p50 adalah nilai ke-5 dan p95 adalah nilai ke-10 (rencana-implementasi-uas bagian 2.4).
    """
    data = sorted(nilai)
    if not data:
        raise ValueError("data kosong")
    if not 0 < p <= 100:
        raise ValueError(f"p harus di antara 0 (tidak termasuk) dan 100: {p}")
    peringkat = max(1, math.ceil(round(p * len(data) / 100, 9)))
    return data[peringkat - 1]


def jalur_log_aman(jalur: str) -> bool:
    """Log bukti tidak boleh ditulis ke results/ (hanya angka resmi dari catat.py yang boleh di sana)."""
    bagian = os.path.normpath(os.path.abspath(jalur)).replace("\\", "/").split("/")
    return "results" not in bagian


def _komit() -> str:
    try:
        hasil = subprocess.run(["git", "-C", ROOT, "rev-parse", "--short", "HEAD"], capture_output=True,
                               text=True, timeout=5)
        cabang = subprocess.run(["git", "-C", ROOT, "rev-parse", "--abbrev-ref", "HEAD"], capture_output=True,
                                text=True, timeout=5)
        if hasil.returncode == 0 and hasil.stdout.strip():
            return f"{hasil.stdout.strip()} ({cabang.stdout.strip() or 'cabang tidak diketahui'})"
    except (OSError, subprocess.SubprocessError):
        pass
    try:  # container tanpa git: baca nama cabang dari .git/HEAD
        with open(os.path.join(ROOT, ".git", "HEAD"), encoding="utf-8") as f:
            return f.read().strip().replace("ref: refs/heads/", "") + " (komit tidak terbaca, git tidak ada)"
    except OSError:
        return "tidak diketahui"


def kepala_log(judul: str, perintah: str, peran: str = "Performance Analyst") -> list:
    """Kepala log bukti (rencana-implementasi-uas bagian 2.6): tanggal, peran, komit, perintah."""
    return [
        f"# {judul}",
        f"# Tanggal : {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC",
        f"# Peran   : {peran}",
        f"# Komit   : {_komit()}",
        f"# Perintah: {perintah}",
    ]


class Pelapor:
    """Mencetak hasil pemeriksaan dengan pola UTS: [ LULUS ] atau [ GAGAL ], lalu KESIMPULAN."""

    def __init__(self):
        self.baris = []
        self.hasil = []

    def cetak(self, teks: str = "") -> None:
        print(teks)
        self.baris.append(teks)

    def periksa(self, nama: str, lulus: bool, ket: str = "") -> None:
        self.hasil.append(bool(lulus))
        self.cetak(f"[ {'LULUS' if lulus else 'GAGAL'} ] {nama}")
        if ket:
            self.cetak(f"           {ket}")

    def dilewati(self, nama: str, ket: str) -> None:
        """Pemeriksaan yang sengaja tidak dijalankan. Tidak dihitung lulus, selalu tercetak."""
        self.cetak(f"[ DILEWATI ] {nama}")
        self.cetak(f"           {ket}")

    def semua_lulus(self) -> bool:
        return bool(self.hasil) and all(self.hasil)

    def simpan(self, jalur: str, kepala=None) -> None:
        if not jalur_log_aman(jalur):
            raise ValueError("Log tidak boleh ditulis ke results/. Pakai docs/bukti/uas/.")
        os.makedirs(os.path.dirname(os.path.abspath(jalur)), exist_ok=True)
        with open(jalur, "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join((kepala or []) + self.baris) + "\n")
