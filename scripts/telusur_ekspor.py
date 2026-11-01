"""Telusuri selisih tingkat byte antara CSV sumber dan ekspor sebuah storage (Data Collection Engineer, hari 4).

Round-trip (`benchmark/cek_roundtrip.py`) membandingkan nilai sel. Skrip ini menjawab pertanyaan lain: kalau SHA-256
berkas ekspor tidak sama dengan CSV sumber, apa yang berbeda? Ada tiga kemungkinan yang dipisahkan:

- identik: berkas sama persis, byte demi byte.
- hanya urutan record: byte dan baris fisik yang dipakai sama persis (sebagai himpunan berganda), isi sel sama,
  hanya urutan record yang berbeda. Ini bukan selisih isi.
- berbeda: ada byte atau baris yang tidak sama, misalnya penulisan kutip, akhir baris, atau nilai sel.

Pembuktian sama isi tetap dari `cek_roundtrip.py` dan `hash_acuan.py periksa`. Skrip ini hanya menjelaskan SHA-256 berkas.

Jalankan dari akar repositori:
    python scripts/telusur_ekspor.py --ekspor exports/delta
    python scripts/telusur_ekspor.py --ekspor exports/redis/glc_redis.csv

Kode keluar 0 kalau identik atau hanya urutan record yang berbeda, 1 kalau berbeda, 2 kalau masukan tidak bisa dibaca.
"""
import argparse
import csv
import hashlib
import io
import sys
from collections import Counter
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from common.kolom import KOLOM_ID  # noqa: E402

SUMBER_BAWAAN = ROOT_DIR / "data" / "raw" / "Global_Landslide_Catalog_Export_rows.csv"


def temukan_berkas(jalur: Path) -> Path:
    if jalur.is_file():
        return jalur
    if jalur.is_dir():
        bagian = sorted(jalur.glob("part-*.csv")) or sorted(jalur.glob("*.csv"))
        if len(bagian) == 1:
            return bagian[0]
        raise ValueError(f"diharapkan tepat satu berkas CSV di {jalur}, ditemukan {len(bagian)}")
    raise FileNotFoundError(f"jalur tidak ditemukan: {jalur}")


def urutan_id(data: bytes) -> list:
    """Daftar event_id sesuai urutan record di berkas (pembaca csv mengurus sel multiline)."""
    baris = list(csv.reader(io.StringIO(data.decode("utf-8"), newline="")))
    indeks = baris[0].index(KOLOM_ID)
    return [b[indeks] for b in baris[1:]]


def bandingkan(sumber: bytes, ekspor: bytes) -> dict:
    """Bandingkan dua isi berkas pada tingkat byte. Mengembalikan kamus hasil, tanpa mencetak."""
    identik = sumber == ekspor
    byte_sama = Counter(sumber) == Counter(ekspor)
    baris_sama = Counter(sumber.split(b"\n")) == Counter(ekspor.split(b"\n"))
    id_sumber, id_ekspor = urutan_id(sumber), urutan_id(ekspor)
    id_sama = sorted(id_sumber, key=int) == sorted(id_ekspor, key=int)
    urutan_sama = id_sumber == id_ekspor
    if identik:
        kesimpulan = "identik"
    elif byte_sama and baris_sama and id_sama and not urutan_sama:
        kesimpulan = "hanya urutan record"
    else:
        kesimpulan = "berbeda"
    return {
        "identik": identik,
        "ukuran_sumber": len(sumber),
        "ukuran_ekspor": len(ekspor),
        "sha_sumber": hashlib.sha256(sumber).hexdigest(),
        "sha_ekspor": hashlib.sha256(ekspor).hexdigest(),
        "byte_sama": byte_sama,
        "baris_fisik_sama": baris_sama,
        "himpunan_id_sama": id_sama,
        "urutan_id_sama": urutan_sama,
        "ekspor_terurut_numerik": id_ekspor == sorted(id_ekspor, key=int),
        "kesimpulan": kesimpulan,
    }


def cetak(hasil: dict) -> None:
    ya = lambda b: "ya" if b else "tidak"  # noqa: E731
    print(f"Ukuran sumber / ekspor      : {hasil['ukuran_sumber']} / {hasil['ukuran_ekspor']} byte")
    print(f"SHA-256 sumber              : {hasil['sha_sumber']}")
    print(f"SHA-256 ekspor              : {hasil['sha_ekspor']}")
    print(f"Berkas identik              : {ya(hasil['identik'])}")
    print(f"Himpunan byte sama          : {ya(hasil['byte_sama'])}")
    print(f"Himpunan baris fisik sama   : {ya(hasil['baris_fisik_sama'])}")
    print(f"Himpunan event_id sama      : {ya(hasil['himpunan_id_sama'])}")
    print(f"Urutan record sama          : {ya(hasil['urutan_id_sama'])}")
    print(f"Ekspor terurut event_id     : {ya(hasil['ekspor_terurut_numerik'])}")
    print(f"Kesimpulan                  : {hasil['kesimpulan']}")


def main() -> int:
    p = argparse.ArgumentParser(description="Telusuri selisih byte antara CSV sumber dan ekspor storage")
    p.add_argument("--ekspor", required=True, help="Satu CSV atau folder berisi satu part-*.csv")
    p.add_argument("--sumber", default=str(SUMBER_BAWAAN), help="CSV asli (bawaan data/raw)")
    a = p.parse_args()
    try:
        sumber = Path(a.sumber).read_bytes()
        ekspor = temukan_berkas(Path(a.ekspor)).read_bytes()
        hasil = bandingkan(sumber, ekspor)
    except (OSError, ValueError, UnicodeDecodeError) as e:
        print(f"[ GALAT ] {e}", file=sys.stderr)
        return 2
    cetak(hasil)
    return 0 if hasil["kesimpulan"] != "berbeda" else 1


if __name__ == "__main__":
    sys.exit(main())
