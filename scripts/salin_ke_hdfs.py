import hashlib
import subprocess
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
NAMA_CSV = "Global_Landslide_Catalog_Export_rows.csv"
JALUR_LOKAL = ROOT_DIR / "data" / "raw" / NAMA_CSV
JALUR_CONTAINER_INPUT = f"/input/raw/{NAMA_CSV}"
JALUR_HDFS = f"/glc/raw/{NAMA_CSV}"
SHA256_DIHARAPKAN = "2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04"


def jalankan_perintah(perintah):
    hasil = subprocess.run(perintah, capture_output=True, text=True, check=True)
    return hasil.stdout.strip()


def salin_dan_verifikasi():
    if not JALUR_LOKAL.exists():
        print(f"Kesalahan: Berkas sumber {JALUR_LOKAL} tidak ditemukan.", file=sys.stderr)
        sys.exit(1)

    print("1. Membuat direktori /glc/raw di HDFS...")
    jalankan_perintah(["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-mkdir", "-p", "/glc/raw"])

    print(f"2. Menyalin {JALUR_CONTAINER_INPUT} ke {JALUR_HDFS}...")
    jalankan_perintah(["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-put", "-f", JALUR_CONTAINER_INPUT, JALUR_HDFS])

    print("3. Memeriksa keberadaan berkas di HDFS...")
    output_ls = jalankan_perintah(["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-ls", JALUR_HDFS])
    print(output_ls)

    print("4. Menghitung checksum SHA-256 dari HDFS...")
    proses_cat = subprocess.Popen(
        ["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-cat", JALUR_HDFS],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    hasher = hashlib.sha256()
    while True:
        chunk = proses_cat.stdout.read(65536)
        if not chunk:
            break
        hasher.update(chunk)

    proses_cat.wait()
    if proses_cat.returncode != 0:
        err = proses_cat.stderr.read().decode("utf-8", errors="ignore")
        print(f"Kesalahan saat membaca berkas dari HDFS: {err}", file=sys.stderr)
        sys.exit(1)

    sha256_hdfs = hasher.hexdigest()
    print(f"SHA-256 HDFS : {sha256_hdfs}")
    print(f"SHA-256 Acuan: {SHA256_DIHARAPKAN}")

    if sha256_hdfs != SHA256_DIHARAPKAN:
        print("Kesalahan: Checksum SHA-256 HDFS tidak cocok dengan acuan!", file=sys.stderr)
        sys.exit(1)

    print("Verifikasi berhasil: Berkas di HDFS identik dengan CSV sumber.")


if __name__ == "__main__":
    salin_dan_verifikasi()
