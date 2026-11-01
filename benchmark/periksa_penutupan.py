#!/usr/bin/env python3
"""Pemeriksa penutupan UTS untuk Performance Analyst (hari 5).

Tanpa opsi, skrip hanya MEMBACA. Ia memeriksa berkas di repositori, bukan menjalankan ulang storage, jadi LULUS berarti bukti
yang tertulis lengkap dan konsisten, bukan bahwa storage sedang sehat. Tidak memakai Spark.

Yang diperiksa:
1. results/ bersih: tidak ada berkas selain .gitkeep dan README.md (gate 9, D9).
2. Laporan round-trip docs/bukti/roundtrip_<storage>.md untuk delta, parquet, redis (gate 6). Tiap laporan harus
   berjudul storage yang sama dengan nama berkasnya, bersumber dari CSV asli, berkesimpulan LULUS, dan memuat pemeriksaan
   nomor 0 sampai 7 masing-masing tepat sekali dan semuanya LULUS. Kesimpulan LULUS dengan satu baris GAGAL ditolak.
3. Log uji asap docs/bukti/uji_asap.log (tugas hari 4): berkesimpulan LULUS, tanpa baris GAGAL, dan memuat bagian lookup
   serta top 10.
4. Opsi baca Delta dan Parquet sama (bagian dari gate 4): delta/muat_raw.py dan parquet/muat_raw.py sama-sama membaca CSV lewat
   baca_csv_mentah dan tidak membaca CSV langsung, dan common/baca_csv.py menetapkan multiLine true.
   Bagian gate 4 yang lain (11.033 baris di Parquet) dibuktikan roundtrip_parquet.md dan muat_parquet.log, bukan skrip ini.
5. Kesegaran bukti: laporan dan log tidak boleh lebih tua dari kode yang menghasilkannya. Waktu sebuah berkas adalah waktu
   komit terakhirnya, atau waktu ubah berkas bila ada perubahan yang belum dikomit. Waktu komit dipakai karena stempel
   waktu di dalam laporan memakai zona waktu komputer yang berbeda-beda. Bukti yang lebih tua dari kodenya diberi
   PERINGATAN, dan dianggap GAGAL kalau memakai --ketat. Kesegaran tidak menyatakan bukti salah, hanya bahwa bukti
   itu belum dibuat dari kode terbaru. Tanpa git, kesegaran tidak diketahui.

Opsi --jalankan-ulang menjalankan ulang storage yang sedang hidup (perlu docker compose, layanan menyala, dan data sudah dimuat):
ekspor Delta, Parquet, dan Redis, round-trip, hash acuan, dan uji asap. Semua keluaran ditulis ke exports/uji_penutupan lewat
EXPORT_DIR dan --laporan, jadi exports/ dan docs/bukti/ milik orang lain tidak tertimpa. Folder itu dibuat dan dihapus skrip.
Kalau sudah ada, skrip berhenti dan tidak menghapus apa pun.

Jalankan dari akar repositori:
    python benchmark/periksa_penutupan.py
    python benchmark/periksa_penutupan.py --ketat
    python benchmark/periksa_penutupan.py --jalankan-ulang

Kode keluar 0 kalau semua lulus, 1 kalau ada yang gagal.
"""
import argparse
import datetime
import os
import re
import shutil
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

BERKAS_DIIZINKAN = {".gitkeep", "README.md"}
STORAGE = ("delta", "parquet", "redis")
NAMA_CSV = "data/raw/Global_Landslide_Catalog_Export_rows.csv"
NAMA_SEMENTARA = "uji_penutupan"
POLA_JUDUL = re.compile(r"^# Laporan round-trip:\s*(\S+)", re.M)
POLA_SUMBER = re.compile(r"^- Sumber:\s*`([^`]+)`", re.M)
POLA_KESIMPULAN = re.compile(r"Kesimpulan:\s*\*\*(LULUS|GAGAL)\*\*")
POLA_PEMERIKSAAN = re.compile(r"^\|\s*(\d)\s*\|[^|]*\|\s*(LULUS|GAGAL)\s*\|", re.M)
POLA_UJI_ASAP = re.compile(r"KESIMPULAN uji asap:\s*(LULUS|GAGAL)")
POLA_BACA_LANGSUNG = re.compile(r"\.format\(\s*[\"']csv[\"']\s*\)|\.csv\(|read\.csv")

# Kode yang menentukan isi tiap bukti. Bukti yang lebih tua dari salah satunya dianggap basi.
KODE_BERSAMA = ["benchmark/cek_roundtrip.py", "common/baca_csv.py"]
KODE_PENENTU = {
    "delta": ["delta/muat_raw.py", "delta/baca_keluar.py"] + KODE_BERSAMA,
    "parquet": ["parquet/muat_raw.py", "parquet/baca_keluar.py"] + KODE_BERSAMA,
    "redis": ["redis/loader.py", "redis/ekspor.py"] + KODE_BERSAMA,
}
KODE_UJI_ASAP = ["benchmark/uji_asap.py", "common/baca_csv.py"]


# ---------------------------------------------------------------- pemeriksaan isi (hanya membaca)

def periksa_results(root=ROOT):
    """Kembalikan (lulus, keterangan). Semua isi results/ (rekursif) selain berkas yang diizinkan dianggap pelanggaran."""
    folder = os.path.join(root, "results")
    if not os.path.isdir(folder):
        return True, "folder results/ tidak ada (dianggap bersih)"
    pelanggar = []
    for akar, _, berkas in os.walk(folder):
        for nama in berkas:
            if nama not in BERKAS_DIIZINKAN:
                pelanggar.append(os.path.relpath(os.path.join(akar, nama), root))
    if pelanggar:
        return False, f"{len(pelanggar)} berkas terlarang: {sorted(pelanggar)[:5]}"
    return True, "hanya berisi .gitkeep atau README.md"


def _baca(jalur):
    with open(jalur, encoding="utf-8") as f:
        return f.read()


def periksa_laporan(storage, root=ROOT, jalur=None):
    """Periksa satu laporan round-trip. `jalur` mengganti lokasi bawaan docs/bukti/roundtrip_<storage>.md."""
    jalur = jalur or os.path.join(root, "docs", "bukti", f"roundtrip_{storage}.md")
    if not os.path.isfile(jalur):
        return False, f"tidak ada: {os.path.relpath(jalur, root)}"
    teks = _baca(jalur)
    judul = POLA_JUDUL.search(teks)
    if not judul:
        return False, "judul '# Laporan round-trip: <storage>' tidak ditemukan"
    if judul.group(1) != storage:
        return False, f"laporan ini untuk '{judul.group(1)}', bukan '{storage}'"
    sumber = POLA_SUMBER.search(teks)
    if not sumber or sumber.group(1) != NAMA_CSV:
        return False, f"sumber bukan {NAMA_CSV}"
    kesimpulan = POLA_KESIMPULAN.search(teks)
    if not kesimpulan:
        return False, "baris kesimpulan tidak ditemukan"
    if kesimpulan.group(1) != "LULUS":
        return False, "kesimpulan GAGAL"
    nomor = {}
    for no, hasil in POLA_PEMERIKSAAN.findall(teks):
        nomor.setdefault(no, []).append(hasil)
    kurang = [str(n) for n in range(8) if str(n) not in nomor]
    if kurang:
        return False, f"pemeriksaan nomor {', '.join(kurang)} tidak ada di tabel"
    ganda = [n for n, v in nomor.items() if len(v) != 1]
    if ganda:
        return False, f"pemeriksaan nomor {', '.join(sorted(ganda))} muncul lebih dari sekali"
    gagal = sorted(n for n, v in nomor.items() if v[0] != "LULUS")
    if gagal:
        return False, f"kesimpulan LULUS tetapi pemeriksaan nomor {', '.join(gagal)} GAGAL"
    return True, "kesimpulan LULUS, pemeriksaan 0 sampai 7 semuanya LULUS"


def periksa_uji_asap(root=ROOT):
    jalur = os.path.join(root, "docs", "bukti", "uji_asap.log")
    if not os.path.isfile(jalur):
        return False, f"tidak ada: {os.path.relpath(jalur, root)}"
    teks = _baca(jalur)
    kesimpulan = POLA_UJI_ASAP.search(teks)
    if not kesimpulan:
        return False, "baris kesimpulan tidak ditemukan"
    if kesimpulan.group(1) != "LULUS":
        return False, "kesimpulan GAGAL"
    gagal = [b.strip() for b in teks.splitlines() if b.strip().startswith("[ GAGAL ]")]
    if gagal:
        return False, f"kesimpulan LULUS tetapi ada {len(gagal)} baris GAGAL, contoh: {gagal[0]}"
    if "[ LULUS ] Lookup event_id" not in teks:
        return False, "tidak ada hasil lookup event_id"
    if "[ LULUS ] Top 10" not in teks:
        return False, "tidak ada hasil top 10"
    return True, "kesimpulan LULUS, tanpa baris GAGAL, memuat lookup dan top 10"


def periksa_opsi_baca(root=ROOT):
    """Delta dan Parquet dimuat dengan opsi baca yang sama karena sama-sama lewat baca_csv_mentah."""
    masalah = []
    for storage in ("delta", "parquet"):
        jalur = os.path.join(root, storage, "muat_raw.py")
        if not os.path.isfile(jalur):
            masalah.append(f"tidak ada: {storage}/muat_raw.py")
            continue
        teks = _baca(jalur)
        if "baca_csv_mentah(" not in teks:
            masalah.append(f"{storage}/muat_raw.py tidak memanggil baca_csv_mentah")
        if POLA_BACA_LANGSUNG.search(teks):
            masalah.append(f"{storage}/muat_raw.py membaca CSV langsung, bukan lewat common/baca_csv.py")
    jalur_bersama = os.path.join(root, "common", "baca_csv.py")
    if not os.path.isfile(jalur_bersama):
        masalah.append("tidak ada: common/baca_csv.py")
    elif not re.search(r"[\"']multiLine[\"']\s*:\s*[\"']true[\"']", _baca(jalur_bersama)):
        masalah.append("common/baca_csv.py tidak menetapkan multiLine true")
    if masalah:
        return False, "; ".join(masalah)
    return True, "delta/muat_raw.py dan parquet/muat_raw.py membaca lewat baca_csv_mentah, multiLine true"


# ---------------------------------------------------------------- kesegaran bukti

def _git(root, *argumen):
    """Jalankan git di `root`. Mengembalikan (kode, keluaran) atau None kalau git tidak ada."""
    try:
        p = subprocess.run(["git", "-C", root, *argumen], capture_output=True, text=True, encoding="utf-8",
                           errors="replace", stdin=subprocess.DEVNULL, timeout=60)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return p.returncode, p.stdout


def waktu_berkas(root, rel):
    """Waktu (detik epoch) berkas terakhir berubah, atau None kalau tidak bisa ditentukan.

    Berkas bersih di git memakai waktu komit terakhirnya. Berkas dengan perubahan yang belum dikomit, atau yang belum
    dilacak git, memakai waktu ubah berkas.
    """
    jalur = os.path.join(root, rel)
    if not os.path.isfile(jalur):
        return None
    status = _git(root, "status", "--porcelain", "--", rel)
    if status is None or status[0] != 0:
        return None
    if status[1].strip():
        return os.path.getmtime(jalur)
    riwayat = _git(root, "log", "-1", "--format=%ct", "--", rel)
    if riwayat and riwayat[0] == 0 and riwayat[1].strip():
        return float(riwayat[1].strip())
    return os.path.getmtime(jalur)


def _tanggal(detik):
    return datetime.datetime.fromtimestamp(detik, tz=datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def periksa_kesegaran(bukti, kode, root=ROOT):
    """Kembalikan (status, keterangan). status: 'segar', 'basi', atau 'tidak diketahui'."""
    waktu_bukti = waktu_berkas(root, bukti)
    if waktu_bukti is None:
        return "tidak diketahui", f"waktu {bukti} tidak bisa ditentukan (git tidak ada, bukan repositori git, atau berkas hilang)"
    lebih_baru = []
    for k in kode:
        waktu_kode = waktu_berkas(root, k)
        if waktu_kode is not None and waktu_kode > waktu_bukti:
            lebih_baru.append(f"{k} ({_tanggal(waktu_kode)})")
    if lebih_baru:
        return "basi", f"{os.path.basename(bukti)} bertanggal {_tanggal(waktu_bukti)}, lebih tua dari {', '.join(lebih_baru)}"
    return "segar", f"tidak ada kode penentu yang lebih baru dari {_tanggal(waktu_bukti)}"


def periksa_semua_kesegaran(root=ROOT):
    hasil = []
    for s in STORAGE:
        hasil.append((f"Kesegaran laporan round-trip {s}", *periksa_kesegaran(f"docs/bukti/roundtrip_{s}.md", KODE_PENENTU[s], root)))
    hasil.append(("Kesegaran log uji asap", *periksa_kesegaran("docs/bukti/uji_asap.log", KODE_UJI_ASAP, root)))
    return hasil


# ---------------------------------------------------------------- menjalankan ulang storage

def _jalankan(perintah, root, batas=1800):
    """Jalankan perintah di `root`. Mengembalikan (kode keluar, keluaran). 127 = perintah tidak ada, 124 = melebihi batas."""
    try:
        p = subprocess.run(perintah, cwd=root, capture_output=True, text=True, encoding="utf-8", errors="replace",
                           stdin=subprocess.DEVNULL, timeout=batas)
    except FileNotFoundError:
        return 127, f"perintah tidak ditemukan: {perintah[0]}"
    except subprocess.TimeoutExpired:
        return 124, "melebihi batas waktu"
    return p.returncode, (p.stdout or "") + (p.stderr or "")


def _di_spark(argumen):
    return ["docker", "compose", "exec", "-T", "-e", f"EXPORT_DIR=/app/exports/{NAMA_SEMENTARA}", "spark", *argumen]


def jalankan_ulang(root=ROOT, jalankan=_jalankan):
    """Ekspor ulang tiga storage, round-trip, hash acuan, dan uji asap, semuanya ke exports/uji_penutupan.

    Mengembalikan daftar (nama, lulus, keterangan). Folder sementara hanya dihapus kalau dibuat oleh fungsi ini.
    """
    folder = os.path.join(root, "exports", NAMA_SEMENTARA)
    if os.path.exists(folder):
        return [("Menjalankan ulang storage", False,
                 f"exports/{NAMA_SEMENTARA} sudah ada. Hapus sendiri kalau memang sisa lama, skrip tidak menghapus folder yang bukan buatannya")]
    os.makedirs(folder)
    hasil = []
    ekspor = {
        "delta": (["python", "delta/baca_keluar.py"], f"exports/{NAMA_SEMENTARA}/delta"),
        "parquet": (["python", "parquet/baca_keluar.py"], f"exports/{NAMA_SEMENTARA}/parquet"),
        "redis": (["python", "redis/ekspor.py"], f"exports/{NAMA_SEMENTARA}/redis/glc_redis.csv"),
    }
    try:
        for s, (perintah, jalur_ekspor) in ekspor.items():
            kode, keluaran = jalankan(_di_spark(perintah), root)
            if kode != 0:
                hasil.append((f"Ekspor {s} dijalankan ulang", False, f"kode keluar {kode}: {keluaran.strip().splitlines()[-1] if keluaran.strip() else 'tanpa keluaran'}"))
                continue
            laporan = f"exports/{NAMA_SEMENTARA}/laporan_{s}.md"
            kode, _ = jalankan(_di_spark(["python", "benchmark/cek_roundtrip.py", "--sumber", NAMA_CSV, "--ekspor", jalur_ekspor,
                                          "--nama", s, "--laporan", laporan]), root)
            ok, ket = periksa_laporan(s, root, jalur=os.path.join(root, laporan))
            hasil.append((f"Round-trip {s} dijalankan ulang", ok and kode == 0, ket if kode == 0 else f"kode keluar {kode}: {ket}"))
            kode, _ = jalankan(_di_spark(["python", "scripts/hash_acuan.py", "periksa", "--ekspor", jalur_ekspor]), root)
            hasil.append((f"Hash acuan {s} dijalankan ulang", kode == 0, "lulus (kode keluar 0)" if kode == 0 else f"kode keluar {kode}"))
        kode, _ = jalankan(_di_spark(["python", "benchmark/uji_asap.py"]), root)
        hasil.append(("Uji asap dijalankan ulang", kode == 0, "lulus (kode keluar 0)" if kode == 0 else f"kode keluar {kode}"))
    finally:
        shutil.rmtree(folder, ignore_errors=True)
    return hasil


# ---------------------------------------------------------------- program utama

def _cetak(daftar, awalan_lulus="LULUS", awalan_tidak="GAGAL"):
    for nama, ok, ket in daftar:
        print(f"[ {awalan_lulus if ok else awalan_tidak} ] {nama}")
        print(f"           {ket}")


def main(root=ROOT, ketat=False, ulang=False):
    hasil = [("results/ bersih dari angka kinerja resmi", *periksa_results(root))]
    for s in STORAGE:
        hasil.append((f"Laporan round-trip {s}", *periksa_laporan(s, root)))
    hasil.append(("Log uji asap", *periksa_uji_asap(root)))
    hasil.append(("Opsi baca Delta dan Parquet sama", *periksa_opsi_baca(root)))

    print("=" * 70)
    _cetak(hasil)

    print("-" * 70)
    kesegaran = [(nama, status == "segar", ket) for nama, status, ket in periksa_semua_kesegaran(root)]
    _cetak(kesegaran, awalan_tidak="GAGAL" if ketat else "PERINGATAN")
    lulus = all(ok for _, ok, _ in hasil) and (not ketat or all(ok for _, ok, _ in kesegaran))
    if not all(ok for _, ok, _ in kesegaran) and not ketat:
        print("           Peringatan tidak mengubah kesimpulan. Pakai --ketat untuk menganggapnya GAGAL.")

    if ulang:
        print("-" * 70)
        print("Menjalankan ulang storage (bisa beberapa menit)")
        ulang_hasil = jalankan_ulang(root)
        _cetak(ulang_hasil)
        lulus = lulus and all(ok for _, ok, _ in ulang_hasil)

    print("=" * 70)
    print(f"KESIMPULAN penutupan UTS (bagian Performance Analyst): {'LULUS' if lulus else 'GAGAL'}")
    return 0 if lulus else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Pemeriksa penutupan UTS (bagian Performance Analyst)")
    ap.add_argument("--ketat", action="store_true", help="Bukti yang lebih tua dari kodenya dianggap GAGAL, bukan peringatan")
    ap.add_argument("--jalankan-ulang", action="store_true", help="Jalankan ulang ekspor, round-trip, hash acuan, dan uji asap (perlu docker compose)")
    a = ap.parse_args()
    sys.exit(main(ketat=a.ketat, ulang=a.jalankan_ulang))
