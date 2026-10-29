#!/usr/bin/env python3
"""Skrip verifikasi round-trip untuk membandingkan CSV sumber dan CSV hasil ekspor storage.
Memenuhi kontrak pengujian UTS Performance Analyst.
"""

import argparse
import csv
import glob
import hashlib
import os
import sys
from datetime import datetime

# Impor daftar kolom asli dari common/kolom.py
try:
    from common.kolom import KOLOM_ASLI, JUMLAH_RECORD_DIHARAPKAN
except ImportError:
    # Fallback jika dijalankan langsung dari folder benchmark
    sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
    from common.kolom import KOLOM_ASLI, JUMLAH_RECORD_DIHARAPKAN


def baca_csv_ke_dict(jalur):
    """Membaca file CSV tunggal atau folder partisi Spark (part-*.csv) 
    menggunakan pustaka standar Python csv dengan newline=''.
    """
    files = []
    if os.path.isdir(jalur):
        # Jika berupa folder Spark, cari file part-*.csv
        files = glob.glob(os.path.join(jalur, "part-*.csv"))
        if not files:
            raise FileNotFoundError(f"Tidak ditemukan berkas part-*.csv di dalam folder: {jalur}")
    elif os.path.isfile(jalur):
        files = [jalur]
    else:
        raise FileNotFoundError(f"Jalur masukan tidak ditemukan: {jalur}")

    records = []
    header = None

    for fpath in files:
        with open(fpath, mode="r", encoding="utf-8", newline="") as f:
            reader = csv.reader(f)
            try:
                file_header = next(reader)
            except StopIteration:
                continue  # Lewati file kosong

            if header is None:
                header = file_header
            elif header != file_header:
                # Menyamakan atau memeriksa konsistensi header jika multi-part
                pass

            for row in reader:
                if not row:
                    continue  # Lewati baris kosong jika ada
                # Petakan baris ke dictionary berdasarkan header file
                if len(row) != len(file_header):
                    raise ValueError(f"Jumlah kolom tidak cocok pada baris di {fpath}. Diharapkan {len(file_header)}, ditemukan {len(row)}.")
                
                row_dict = dict(zip(file_header, row))
                records.append(row_dict)

    return header, records


def hitung_hash_record(row_dict):
    """Menghitung SHA-256 per record dari 31 nilai urut KOLOM_ASLI 
    yang digabung dengan pemisah \x1f.
    """
    nilai_list = []
    for kolom in KOLOM_ASLI:
        # Ambil nilai, default string kosong jika kolom tidak ada
        val = row_dict.get(kolom, "")
        if val is None:
            val = ""
        nilai_list.append(str(val))
    
    gabungan = "\x1f".join(nilai_list)
    return hashlib.sha256(gabungan.encode("utf-8")).hexdigest()


def normalisasi_record(row_dict, header_file):
    """Menyesuaikan urutan kolom agar sesuai persis dengan KOLOM_ASLI."""
    normalized = {}
    for kol in KOLOM_ASLI:
        normalized[kol] = row_dict.get(kol, "")
    return normalized


def jalankan_cek(sumber_path, ekspor_path, nama_storage, jumlah_diharapkan):
    print(f"[*] Memulai round-trip check untuk storage: {nama_storage}")
    print(f"    Sumber : {sumber_path}")
    print(f"    Ekspor : {ekspor_path}")

    # 1. Baca data sumber
    header_sumber, data_sumber_raw = baca_csv_ke_dict(sumber_path)
    # 2. Baca data ekspor
    header_ekspor, data_ekspor_raw = baca_csv_ke_dict(ekspor_path)

    hasil_pemeriksaan = []

    # Pemeriksaan 1: Jumlah record sumber sama dengan angka acuan
    n_sumber = len(data_sumber_raw)
    cek_1 = (n_sumber == jumlah_diharapkan)
    hasil_pemeriksaan.append(("1. Jumlah record sumber sesuai acuan", cek_1, f"Diharapkan {jumlah_diharapkan}, didapat {n_sumber}"))

    # Pemeriksaan 2: Jumlah record ekspor sama dengan sumber
    n_ekspor = len(data_ekspor_raw)
    cek_2 = (n_ekspor == n_sumber)
    hasil_pemeriksaan.append(("2. Jumlah record ekspor sama dengan sumber", cek_2, f"Sumber {n_sumber}, Ekspor {n_ekspor}"))

    # Proses normalisasi urutan kolom dan hitung hash untuk sumber
    sumber_processed = []
    sumber_ids = set()
    sumber_hashes = {}
    sumber_multiline_count = 0

    for r in data_sumber_raw:
        norm = normalisasi_record(r, header_sumber)
        ev_id = norm.get("event_id", "")
        sumber_ids.add(ev_id)
        
        # Deteksi multiline atau baris baru di dalam sel sumber (misal pada deskripsi)
        is_multiline = any("\n" in val or "\r" in val for val in norm.values())
        if is_multiline:
            sumber_multiline_count += 1

        h = hitung_hash_record(norm)
        sumber_hashes[ev_id] = {
            "hash": h,
            "data": norm,
            "is_multiline": is_multiline
        }

    # Proses untuk ekspor
    ekspor_processed = []
    ekspor_ids = set()
    ekspor_hashes = {}
    ekspor_multiline_count = 0
    id_ganda_ekspor = False

    for r in data_ekspor_raw:
        norm = normalisasi_record(r, header_ekspor)
        ev_id = norm.get("event_id", "")
        if ev_id in ekspor_ids:
            id_ganda_ekspor = True
        ekspor_ids.add(ev_id)

        is_multiline = any("\n" in val or "\r" in val for val in norm.values())
        if is_multiline:
            ekspor_multiline_count += 1

        h = hitung_hash_record(norm)
        ekspor_hashes[ev_id] = {
            "hash": h,
            "data": norm,
            "is_multiline": is_multiline
        }

    # Pemeriksaan 3: Himpunan event_id sama
    cek_3 = (sumber_ids == ekspor_ids)
    selisih_id_sumber_ekspor = sumber_ids - ekspor_ids
    selisih_id_ekspor_sumber = ekspor_ids - sumber_ids
    info_3 = "Himpunan identik" if cek_3 else f"Hilang di ekspor: {len(selisih_id_sumber_ekspor)}, Ekstra: {len(selisih_id_ekspor_sumber)}"
    hasil_pemeriksaan.append(("3. Himpunan event_id sama", cek_3, info_3))

    # Pemeriksaan 4: Tidak ada event_id ganda di kedua sisi
    ada_ganda_sumber = len(data_sumber_raw) != len(sumber_ids)
    cek_4 = not ada_ganda_sumber and not id_ganda_ekspor
    hasil_pemeriksaan.append(("4. Tidak ada event_id ganda", cek_4, "Bersih dari duplikasi event_id"))

    # Pemeriksaan 5: SHA-256 per record sama
    hash_berbeda = []
    for ev_id in sumber_ids:
        if ev_id in ekspor_hashes:
            if sumber_hashes[ev_id]["hash"] != ekspor_hashes[ev_id]["hash"]:
                hash_berbeda.append(ev_id)
    cek_5 = (len(hash_berbeda) == 0)
    info_5 = "Semua hash identik" if cek_5 else f"Terdapat {len(hash_berbeda)} record dengan hash berbeda"
    hasil_pemeriksaan.append(("5. SHA-256 per record sama", cek_5, info_5))

    # Pemeriksaan 6: Himpunan record dengan baris baru di dalam sel sama (7 record acuan)
    sumber_multiline_ids = {ev_id for ev_id, info in sumber_hashes.items() if info["is_multiline"]}
    ekspor_multiline_ids = {ev_id for ev_id, info in ekspor_hashes.items() if info["is_multiline"]}
    cek_6 = (sumber_multiline_ids == ekspor_multiline_ids)
    hasil_pemeriksaan.append(("6. Himpunan record multiline sama", cek_6, f"Sumber multiline: {len(sumber_multiline_ids)}, Ekspor multiline: {len(ekspor_multiline_ids)}"))

    # Pemeriksaan 7: Jumlah nilai kosong per kolom sama
    kosong_sumber = {kol: 0 for kol in KOLOM_ASLI}
    for info in sumber_hashes.values():
        for kol in KOLOM_ASLI:
            if not info["data"].get(kol, "").strip():
                kosong_sumber[kol] += 1

    kosong_ekspor = {kol: 0 for kol in KOLOM_ASLI}
    for info in ekspor_hashes.values():
        for kol in KOLOM_ASLI:
            if not info["data"].get(kol, "").strip():
                kosong_ekspor[kol] += 1

    kolom_kosong_berbeda = []
    for kol in KOLOM_ASLI:
        if kosong_sumber[kol] != kosong_ekspor[kol]:
            kolom_kosong_berbeda.append((kol, kosong_sumber[kol], kosong_ekspor[kol]))

    cek_7 = (len(kolom_kosong_berbeda) == 0)
    info_7 = "Jumlah nilai kosong per kolom identik" if cek_7 else f"Perbedaan pada kolom: {kolom_kosong_berbeda}"
    hasil_pemeriksaan.append(("7. Jumlah nilai kosong per kolom sama", cek_7, info_7))

    # Cetak hasil ke terminal
    print("\n" + "="*60)
    print(f"HASIL ROUND-TRIP CHECK: {nama_storage.upper()}")
    print("="*60)
    semua_lulus = True
    for desc, status, ket in hasil_pemeriksaan:
        status_str = "[ LULUS ]" if status else "[ GAGAL ]"
        print(f"{status_str} {desc}")
        print(f"          Detail: {ket}")
        if not status:
            semua_lulus = False
    print("="*60)

    # Simpan laporan markdown ke docs/bukti/
    os.makedirs("docs/bukti", exist_ok=True)
    laporan_path = f"docs/bukti/roundtrip_{nama_storage}.md"
    
    with open(laporan_path, "w", encoding="utf-8") as f:
        f.write(f"# Laporan Round-Trip Check: {nama_storage}\n\n")
        f.write(f"- **Waktu Pengujian**: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"- **File Sumber**: {sumber_path}\n")
        f.write(f"- **File/Folder Ekspor**: {ekspor_path}\n")
        f.write(f"- **Status Akhir**: **{'LULUS' if semua_lulus else 'GAGAL'}**\n\n")
        f.write("## Rangkuman Pemeriksaan\n\n")
        f.write("| No | Pemeriksaan | Status | Keterangan |\n")
        f.write("|---|---|---|---|\n")
        for i, (desc, status, ket) in enumerate(hasil_pemeriksaan, 1):
            s_str = "LULUS" if status else "GAGAL"
            f.write(f"| {i} | {desc} | {s_str} | {ket} |\n")

        if hash_berbeda:
            f.write("\n## Contoh Event ID dengan Hash Berbeda\n")
            f.write(f"Daftar sebagaian event_id yang hash-nya tidak cocok: `{hash_berbeda[:10]}`\n")

    print(f"[*] Laporan markdown disimpan di: {laporan_path}\n")

    return 0 if semua_lulus else 1


def main():
    parser = argparse.ArgumentParser(description="Skrip Verifikasi Round-Trip GLC Big Data")
    parser.add_argument("--sumber", required=True, help="Jalur ke CSV sumber asli")
    parser.add_argument("--ekspor", required=True, help="Jalur ke file CSV ekspor atau folder part-*.csv")
    parser.add_argument("--nama", required=True, help="Nama storage (contoh: delta, parquet, redis)")
    parser.add_argument("--jumlah-diharapkan", type=int, default=JUMLAH_RECORD_DIHARAPKAN, help="Jumlah record yang diharapkan")

    args = parser.parse_args()

    exit_code = jalankan_cek(
        sumber_path=args.sumber,
        ekspor_path=args.ekspor,
        nama_storage=args.nama,
        jumlah_diharapkan=args.jumlah_diharapkan
    )
    sys.exit(exit_code)


if __name__ == "__main__":
    main()