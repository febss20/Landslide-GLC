"""Ekspor semua HASH `glc:v0:event:*` ke CSV 31 kolom asli (Storage Engineer A, hari 3).

Aturan (docs/kontrak-teknis.md bagian 4 dan 5):
- Field yang tidak ada di HASH diisi string kosong (D4).
- Field di luar 31 kolom asli dianggap kesalahan dan membuat ekspor gagal. Kolom `tahun` tidak boleh ada.
- Ekspor menolak berjalan kalau `glc:current` tidak bernilai 0. Penanda itu ditulis pemuat paling akhir (D22),
  jadi tanpa penanda berarti muat belum selesai atau gagal.
- Memakai pustaka csv standar, UTF-8, newline="" dan akhir baris LF seperti CSV sumber.
- Urutan baris menurut event_id. Urutan tidak memengaruhi pembanding, tetapi membuat ekspor mudah dibandingkan.

Pembuktian sama persis dengan CSV asli dilakukan benchmark/cek_roundtrip.py, bukan skrip ini.

Jalankan dari akar repositori di container spark (jangan dengan `python -m`, lihat D11):
    python redis/ekspor.py

Kode keluar 0 kalau ekspor tertulis, 1 kalau ditolak.
"""
import csv
import os
import sys

from common.config import EXPORT_REDIS, KUNCI_VERSI, PREFIX_EVENT, REDIS_HOST, REDIS_PORT
from common.kolom import KOLOM_ASLI, KOLOM_ID

UKURAN_BATCH = 500


def bentuk_baris(isi: dict) -> list:
    """Satu HASH menjadi satu baris 31 kolom urut KOLOM_ASLI. Field yang tidak ada diisi string kosong."""
    asing = sorted(set(isi) - set(KOLOM_ASLI))
    if asing:
        raise ValueError(f"field di luar 31 kolom asli: {asing}")
    return [isi.get(k, "") for k in KOLOM_ASLI]


def urutkan(baris: list) -> list:
    indeks = KOLOM_ASLI.index(KOLOM_ID)
    return sorted(baris, key=lambda b: int(b[indeks]))


def tulis_csv(jalur: str, baris: list) -> None:
    os.makedirs(os.path.dirname(jalur), exist_ok=True)
    with open(jalur, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(KOLOM_ASLI)
        w.writerows(baris)


def main() -> int:
    # Impor di sini supaya fungsi di atas bisa diuji tanpa pustaka redis-py dan tanpa server.
    import redis

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    versi = r.get(KUNCI_VERSI)
    print(f"[*] {KUNCI_VERSI}: {versi!r}")
    if versi != "0":
        print(f"[ GAGAL ] {KUNCI_VERSI} tidak bernilai 0. Muat Redis belum selesai atau gagal.", file=sys.stderr)
        print("          Jalankan python redis/loader.py lebih dulu.", file=sys.stderr)
        return 1

    kunci = sorted(r.scan_iter(match=f"{PREFIX_EVENT}:*", count=1000))
    print(f"[*] HASH ditemukan: {len(kunci)}")

    baris = []
    for awal in range(0, len(kunci), UKURAN_BATCH):
        pipa = r.pipeline(transaction=False)
        for k in kunci[awal:awal + UKURAN_BATCH]:
            pipa.hgetall(k)
        for k, isi in zip(kunci[awal:awal + UKURAN_BATCH], pipa.execute()):
            try:
                baris.append(bentuk_baris(isi))
            except ValueError as e:
                print(f"[ GAGAL ] {k}: {e}", file=sys.stderr)
                return 1

    tulis_csv(EXPORT_REDIS, urutkan(baris))
    ukuran = os.path.getsize(EXPORT_REDIS)
    print(f"[*] Ekspor: {EXPORT_REDIS} ({len(baris)} record, {len(KOLOM_ASLI)} kolom, {ukuran} byte)")
    print("Langkah berikut, pembuktian round-trip:")
    print("  python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv "
          "--ekspor exports/redis/glc_redis.csv --nama redis")
    return 0


if __name__ == "__main__":
    sys.exit(main())
