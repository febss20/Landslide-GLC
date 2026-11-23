"""Penulis CSV hasil UAS. Pemanggil wajib mengaktifkan --catat."""
import csv
from pathlib import Path
from common.config import RESULTS_DIR

# Kontrak rencana implementasi bagian 2.4, D30 U4.
KOLOM_RESULTS = {'load.csv': ['waktu_utc', 'skenario', 'storage', 'versi_sumber', 'ulangan', 'baris', 'detik', 'baris_per_detik', 'catatan'], 'q1_q3.csv': ['waktu_utc', 'skenario', 'storage', 'query', 'parameter', 'cache', 'ulangan', 'ms', 'baris_hasil'], 'q4.csv': ['waktu_utc', 'skenario', 'storage', 'versi', 'cache', 'ulangan', 'ms', 'baris_hasil'], 'q5.csv': ['waktu_utc', 'skenario', 'storage', 'putaran', 'varian', 'baris_koreksi', 'baris_diperbarui', 'file_ditambah', 'file_dihapus', 'detik'], 'q6.csv': ['waktu_utc', 'skenario', 'storage', 'versi_dibaca', 'cache', 'ulangan', 'ms', 'selisih_korban', 'baris_berubah', 'persiapan_detik', 'persiapan_byte'], 'ukuran.csv': ['waktu_utc', 'skenario', 'storage', 'tahap', 'byte_data', 'byte_log', 'byte_total', 'jumlah_file', 'jumlah_kunci', 'byte_csv_sumber', 'rasio_csv'], 'docker_stats/{sesi}.csv': ['waktu_utc', 'sesi', 'container', 'cpu_persen', 'mem_byte', 'mem_batas_byte'], 'pemulihan.csv': ['waktu_utc', 'skenario', 'jenis', 'kunci_sebelum', 'kunci_sesudah', 'detik', 'used_memory'], 'konkurensi.csv': ['waktu_utc', 'skenario', 'storage', 'query', 'klien', 'durasi_detik', 'jumlah_query', 'qps', 'p50_ms', 'p95_ms'], 'ringkasan.csv': ['skenario', 'storage', 'query', 'versi', 'cache', 'n', 'p50_ms', 'p95_ms']}


def tambah_baris(nama, baris):
    relatif = Path(nama)
    if relatif.is_absolute() or ".." in relatif.parts:
        raise ValueError("Nama hasil harus relatif terhadap results")
    kunci = relatif.as_posix()
    if relatif.parent.as_posix() == "docker_stats" and relatif.suffix == ".csv":
        kunci = "docker_stats/{sesi}.csv"
    if kunci not in KOLOM_RESULTS:
        raise ValueError("Berkas hasil tidak dikenal")
    kolom = KOLOM_RESULTS[kunci]
    if set(baris) != set(kolom):
        raise ValueError("Kolom baris berbeda dari kontrak results")
    tujuan = RESULTS_DIR / relatif
    nilai = dict(baris)
    for k in kolom:
        if nilai[k] is not None and nilai[k] != "" and (k in ("detik", "ms") or k.endswith("_detik") or k.endswith("_ms")):
            nilai[k] = format(float(nilai[k]), ".3f")
    tujuan.parent.mkdir(parents=True, exist_ok=True)
    with tujuan.open("a+", encoding="utf-8", newline="") as f:
        f.seek(0)
        header = next(csv.reader(f), None)
        if header is not None and header != kolom:
            raise ValueError("Header berkas berbeda dari kontrak results")
        f.seek(0, 2)
        penulis = csv.DictWriter(f, fieldnames=kolom, lineterminator="\n")
        if header is None:
            penulis.writeheader()
        penulis.writerow(nilai)
