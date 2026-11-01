"""Pemuat Redis dari tabel Delta versionAsOf 0 (Storage Engineer A, hari 3).

Pemetaan (docs/kontrak-teknis.md bagian 5, rincian di redis/kunci.md):
- HASH `glc:v0:event:{event_id}` berisi semua kolom asli yang tidak kosong, nilai teks persis.
- Sorted set `glc:v0:z:fatality`: anggota event_id, skor fatality_count (hanya yang terisi).
- `glc:current` = 0, ditulis paling akhir dan hanya kalau verifikasi data lulus (D22).

Muat ulang aman: semua kunci berawalan `glc:v0:` dan `glc:current` dihapus dengan UNLINK sebelum menulis.
Redis hanya turunan Delta. Kalau datanya salah, jalankan ulang skrip ini, jangan perbaiki langsung di Redis.

Jalankan dari akar repositori di container spark (jangan dengan `python -m`, lihat D11):
    python redis/loader.py

Kode keluar 0 kalau semua pemeriksaan lulus, 1 kalau ada yang gagal.
"""
import math
import sys

from common.config import DELTA_V0, KUNCI_VERSI, KUNCI_ZSET_KORBAN, PREFIX_EVENT, REDIS_HOST, REDIS_PORT
from common.kolom import (
    JUMLAH_ANGGOTA_ZSET_DIHARAPKAN,
    JUMLAH_RECORD_DIHARAPKAN,
    KOLOM_ASLI,
    KOLOM_ID,
    KOLOM_KORBAN,
)

AWALAN_V0 = "glc:v0:"
VERSI_DELTA = 0
UKURAN_BATCH = 500


def kosong(nilai) -> bool:
    """Kosong berarti NULL atau string kosong (D4). Spasi saja bukan kosong."""
    return nilai is None or nilai == ""


def isi_hash(baris) -> dict:
    """Kolom asli yang tidak kosong, nilainya teks persis seperti di sumber."""
    return {k: baris[k] for k in KOLOM_ASLI if not kosong(baris[k])}


def skor_korban(nilai: str) -> float:
    """Skor sorted set dari fatality_count. Hanya skor yang menjadi angka (D7)."""
    skor = float(nilai)
    if math.isnan(skor) or math.isinf(skor):
        raise ValueError(f"skor bukan bilangan terhingga: {nilai!r}")
    return skor


def siapkan(daftar_baris):
    """Ubah baris sumber menjadi (HASH per event_id, anggota sorted set). Tidak menyentuh Redis."""
    hash_per_id = {}
    zset = {}
    for baris in daftar_baris:
        isi = isi_hash(baris)
        if KOLOM_ID not in isi:
            raise ValueError("ada baris tanpa event_id")
        eid = isi[KOLOM_ID]
        if eid in hash_per_id:
            raise ValueError(f"event_id ganda di sumber: {eid}")
        hash_per_id[eid] = isi
        if KOLOM_KORBAN in isi:
            try:
                zset[eid] = skor_korban(isi[KOLOM_KORBAN])
            except ValueError as e:
                raise ValueError(f"fatality_count event_id {eid} tidak bisa jadi angka: {e}") from e
    return hash_per_id, zset


def baca_delta(spark):
    """Baca 31 kolom asli dari Delta versionAsOf 0. Kolom partisi `tahun` tidak ikut."""
    df = spark.read.format("delta").option("versionAsOf", VERSI_DELTA).load(DELTA_V0)
    hilang = [k for k in KOLOM_ASLI if k not in df.columns]
    if hilang:
        raise ValueError(f"kolom asli hilang di Delta: {hilang}")
    return [r.asDict() for r in df.select(*KOLOM_ASLI).collect()]


def hapus_kunci_lama(r) -> int:
    """UNLINK semua kunci berawalan glc:v0: dan penanda glc:current. Mengembalikan jumlah yang terhapus."""
    jumlah = 0
    batch = []
    for kunci in r.scan_iter(match=f"{AWALAN_V0}*", count=1000):
        batch.append(kunci)
        if len(batch) >= 1000:
            jumlah += r.unlink(*batch)
            batch = []
    if batch:
        jumlah += r.unlink(*batch)
    jumlah += r.unlink(KUNCI_VERSI)
    return jumlah


def tulis(r, hash_per_id: dict, zset: dict) -> None:
    pipa = r.pipeline(transaction=False)
    for i, (eid, isi) in enumerate(hash_per_id.items(), 1):
        pipa.hset(f"{PREFIX_EVENT}:{eid}", mapping=isi)
        if i % UKURAN_BATCH == 0:
            pipa.execute()
    pipa.execute()
    anggota = list(zset.items())
    for awal in range(0, len(anggota), UKURAN_BATCH):
        r.zadd(KUNCI_ZSET_KORBAN, dict(anggota[awal:awal + UKURAN_BATCH]))


def verifikasi(r, daftar_baris) -> list:
    """Baca balik Redis dan bandingkan dengan sumber. Mengembalikan daftar (nama, lulus, keterangan).

    Pembandingan isi HASH memakai baris sumber langsung, bukan hasil isi_hash(), supaya salah pemetaan terdeteksi.
    """
    hasil = []

    n_sumber = len(daftar_baris)
    hasil.append(("Jumlah baris sumber", n_sumber == JUMLAH_RECORD_DIHARAPKAN,
                  f"diharapkan {JUMLAH_RECORD_DIHARAPKAN}, didapat {n_sumber}"))

    kunci_hash = sorted(r.scan_iter(match=f"{PREFIX_EVENT}:*", count=1000))
    hasil.append(("Jumlah HASH", len(kunci_hash) == JUMLAH_RECORD_DIHARAPKAN,
                  f"diharapkan {JUMLAH_RECORD_DIHARAPKAN}, didapat {len(kunci_hash)}"))

    jumlah_zset = r.zcard(KUNCI_ZSET_KORBAN)
    hasil.append(("Anggota sorted set", jumlah_zset == JUMLAH_ANGGOTA_ZSET_DIHARAPKAN,
                  f"diharapkan {JUMLAH_ANGGOTA_ZSET_DIHARAPKAN}, didapat {jumlah_zset}"))

    jumlah_kunci_v0 = sum(1 for _ in r.scan_iter(match=f"{AWALAN_V0}*", count=1000))
    harapan_kunci_v0 = JUMLAH_RECORD_DIHARAPKAN + 1
    hasil.append(("Kunci berawalan glc:v0: hanya HASH dan sorted set", jumlah_kunci_v0 == harapan_kunci_v0,
                  f"diharapkan {harapan_kunci_v0}, didapat {jumlah_kunci_v0}"))

    # Isi tiap HASH: field yang ada sama dengan sumber, field yang tidak ada berarti sumbernya kosong.
    pipa = r.pipeline(transaction=False)
    for baris in daftar_baris:
        pipa.hgetall(f"{PREFIX_EVENT}:{baris[KOLOM_ID]}")
    isi_redis = pipa.execute()
    salah = []
    for baris, isi in zip(daftar_baris, isi_redis):
        ok = set(isi) <= set(KOLOM_ASLI)
        for k in KOLOM_ASLI:
            if k in isi:
                ok = ok and isi[k] == baris[k]
            else:
                ok = ok and kosong(baris[k])
        if not ok:
            salah.append(baris[KOLOM_ID])
    hasil.append(("Isi setiap HASH sama dengan sumber (31 kolom, kosong tidak disimpan)", not salah,
                  "semua cocok" if not salah else f"{len(salah)} HASH berbeda, contoh event_id {salah[:5]}"))

    # Sorted set: himpunan anggota dan skor sama dengan baris yang fatality_count-nya terisi.
    harapan_zset = {b[KOLOM_ID]: float(b[KOLOM_KORBAN]) for b in daftar_baris if not kosong(b[KOLOM_KORBAN])}
    zset_redis = dict(r.zrange(KUNCI_ZSET_KORBAN, 0, -1, withscores=True))
    hasil.append(("Anggota dan skor sorted set sama dengan sumber", zset_redis == harapan_zset,
                  f"{len(zset_redis)} anggota, {len(harapan_zset)} dari sumber"))

    return hasil


def verifikasi_versi(r) -> list:
    """Periksa penanda versi. Dipanggil setelah glc:current ditulis."""
    versi = r.get(KUNCI_VERSI)
    return [(f"{KUNCI_VERSI} bernilai {VERSI_DELTA}", versi == str(VERSI_DELTA),
             f"diharapkan {VERSI_DELTA}, didapat {versi!r}")]


def cetak_hasil(hasil) -> bool:
    for nama, ok, ket in hasil:
        print(f"[ {'LULUS' if ok else 'GAGAL'} ] {nama}: {ket}")
    return all(ok for _, ok, _ in hasil)


def main() -> int:
    # Impor di sini supaya fungsi pemetaan bisa diuji tanpa Spark dan tanpa layanan Redis.
    import redis

    from common.spark import buat_spark, jalur_ada

    print(f"[*] Sumber : Delta versionAsOf {VERSI_DELTA} di {DELTA_V0}")
    print(f"[*] Tujuan : {REDIS_HOST}:{REDIS_PORT}")

    spark = buat_spark("redis_loader")
    try:
        if not jalur_ada(spark, DELTA_V0):
            print(f"[ GAGAL ] Tabel Delta tidak ada di HDFS: {DELTA_V0}", file=sys.stderr)
            print("          Jalankan python delta/muat_raw.py lebih dulu.", file=sys.stderr)
            return 1
        daftar_baris = baca_delta(spark)
    finally:
        spark.stop()
    print(f"[*] Dibaca dari Delta versionAsOf {VERSI_DELTA}: {len(daftar_baris)} baris")

    hash_per_id, zset = siapkan(daftar_baris)

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    dihapus = hapus_kunci_lama(r)
    print(f"[*] UNLINK kunci lama ({AWALAN_V0}* dan {KUNCI_VERSI}): {dihapus}")

    tulis(r, hash_per_id, zset)
    print(f"[*] Ditulis: {len(hash_per_id)} HASH dan {len(zset)} anggota sorted set")

    print("[*] Verifikasi baca balik")
    print("=" * 70)
    data_lulus = cetak_hasil(verifikasi(r, daftar_baris))
    if not data_lulus:
        print("=" * 70)
        print(f"[ GAGAL ] {KUNCI_VERSI} tidak ditulis karena verifikasi data gagal")
        print("KESIMPULAN muat Redis: GAGAL")
        return 1

    r.set(KUNCI_VERSI, VERSI_DELTA)  # paling akhir
    versi_lulus = cetak_hasil(verifikasi_versi(r))
    print("=" * 70)
    print(f"KESIMPULAN muat Redis: {'LULUS' if versi_lulus else 'GAGAL'}")
    return 0 if versi_lulus else 1


if __name__ == "__main__":
    sys.exit(main())
