# longsor-glc-v2: Katalog Longsor NASA GLC (Delta Lake, Redis, HDFS + Parquet)

Tugas 2 Big Data, Studi Kasus 1. Kelompok 5, Kelas D. Project Lead: Alif Rasyid Febriansyah.

## Target UTS

Data GLC mentah (11.033 record, 31 kolom, 7 record dengan baris baru di dalam sel) **masuk** ke tiga storage lalu **keluar** lagi dengan isi yang sama persis. Tidak ada cleaning.
UTS hanya membahas bagaimana data disimpan, dan bentuk fisiknya dirangkum di `docs/struktur-penyimpanan.md`.
Pre-processing (cleaning dan revisi R1 sampai R5), analitik, dan query (Q1 sampai Q6 beserta pengujian kinerja) dikerjakan di UAS, begitu juga Delta v1 sampai v5 dan S2 sampai S4.

| Storage | Isi setelah dimuat | Keluar lewat |
|---|---|---|
| Delta Lake di HDFS | Tabel v0 dalam satu commit, 21 partisi `tahun`, 11.033 baris | `delta/baca_keluar.py` (`versionAsOf 0`) |
| Parquet di HDFS | Baseline Snappy, 21 partisi `tahun`, 11.033 baris | `parquet/baca_keluar.py` |
| Redis | 11.033 HASH, sorted set 9.648 anggota, `glc:current` = 0 | `redis/ekspor.py` |

Status tiap syarat lulus ada di `docs/gate-uts.md` dan progres harian di `docs/progres/`.
Dokumen acuan lengkap ada di GDocs kelompok: tab Rancangan, Pembagian Peran, dan Rencana UTS Baru (5 Hari).

## Prasyarat

- Docker Desktop dengan Compose v2. Beri memori 6 GB atau lebih.
- Python 3 di komputer, hanya untuk `scripts/salin_ke_hdfs.py` dan uji unit. Skrip lain jalan di container `spark`.
- Internet pada run pertama: image Docker dan jar Delta diunduh. Jar tersimpan di volume `ivy_cache`.
- Versi dikunci (Hadoop 3.3.6, PySpark 3.5.3, delta-spark 3.2.1, redis-py 5.0.8, Redis 7). Jangan diubah. Tabel verifikasinya ada di `docs/versi.md`.

Semua perintah dijalankan dari akar repositori. Di PowerShell, tulis tiap perintah dalam **satu baris**. Tanda `\` untuk pindah baris hanya berlaku di Bash.

## Langkah dari nol

### 1. Nyalakan layanan

```
docker compose up -d --build
docker compose ps
```

Empat layanan harus berjalan: `namenode`, `datanode`, `redis`, `spark`. Tunggu sekitar satu menit sampai `namenode` berstatus `healthy`.
Pemeriksaan lain ada di `docker/README.md`.

### 2. Salin CSV mentah ke HDFS

```
python scripts/salin_ke_hdfs.py
```

Skrip ini harus dijalankan dari komputer (bukan dari container `spark`) karena memakai perintah `docker`. Ia membandingkan SHA-256 salinan di HDFS dengan
`2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04` dan harus melaporkan identik.

### 3. Muat data ke tiga storage

```
docker compose exec -T spark python delta/muat_raw.py
docker compose exec -T spark python parquet/muat_raw.py
docker compose exec -T spark python redis/loader.py
```

Urutannya tidak boleh dibalik untuk Redis: pemuat Redis membaca Delta `versionAsOf 0`, jadi Delta harus ada lebih dulu.
Setiap skrip mencetak uji cepat dan berakhir dengan `LULUS` atau `GAGAL`. Run pertama lebih lama karena mengunduh jar Delta.

### 4. Ekspor ke CSV (data keluar)

```
docker compose exec -T spark python delta/baca_keluar.py
docker compose exec -T spark python parquet/baca_keluar.py
docker compose exec -T spark python redis/ekspor.py
```

Hasilnya ada di `exports/delta`, `exports/parquet`, dan `exports/redis/glc_redis.csv` (folder `exports/` tidak ikut Git).

### 5. Buktikan ekspor sama dengan CSV asli

```
docker compose exec -T spark python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/delta --nama delta --laporan exports/laporan_delta.md
docker compose exec -T spark python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/parquet --nama parquet --laporan exports/laporan_parquet.md
docker compose exec -T spark python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/redis/glc_redis.csv --nama redis --laporan exports/laporan_redis.md
docker compose exec -T spark python scripts/hash_acuan.py periksa --ekspor exports/delta
docker compose exec -T spark python scripts/hash_acuan.py periksa --ekspor exports/parquet
docker compose exec -T spark python scripts/hash_acuan.py periksa --ekspor exports/redis/glc_redis.csv
```

Yang diharapkan: `KESIMPULAN ... LULUS` pada pemeriksaan 0 sampai 7 untuk ketiganya, dan pada hash acuan 11.033 record cocok serta 7 dari 7 record multiline utuh.
Laporan ditulis ke `exports/laporan_<nama>.md` (tidak ikut Git), sehingga berkas bukti di `docs/bukti/` tidak berubah.
Untuk memperbarui laporan resmi `docs/bukti/roundtrip_<nama>.md`, misalnya sesudah kode muat atau ekspor berubah, jalankan perintah `cek_roundtrip.py` yang sama tanpa `--laporan`, lalu komit hasilnya.

Berkas ekspor boleh tidak sama persis dengan CSV asli pada tingkat byte. Yang dijamin sama adalah isi setiap sel. Penyebab SHA-256 berkas berbeda bisa ditelusuri dengan
`python scripts/telusur_ekspor.py --ekspor exports/delta`.

### 6. Uji asap baca

```
docker compose exec -T spark python benchmark/uji_asap.py
```

Skrip menanyakan lookup beberapa `event_id` (bawaan 4924, 955, 10979, 236) dan 10 skor `fatality_count` teratas ke Delta, Parquet, dan Redis, lalu memeriksa jawabannya sama.
Yang diperiksa kebenaran jawaban, bukan kecepatan, dan tidak ada waktu yang dicatat. Harus berakhir dengan `KESIMPULAN uji asap: LULUS`.
Opsi `--event-id` memilih id lain dan `--log jalur` menyalin keluaran ke berkas (tidak boleh di `results/`). Perlu Redis sudah dimuat dan Delta serta Parquet ada di HDFS.

### 7. Uji unit

```
python -m unittest discover -s tests
```

Uji ini tidak butuh Docker, Spark, atau Redis.

## Muat ulang

Semua pemuat aman dijalankan ulang dan hasilnya tetap sama:

| Storage | Cara muat ulang | Hasil yang tetap |
|---|---|---|
| Delta | `python delta/muat_raw.py --muat-ulang` | Tabel dihapus lalu ditulis dari awal. Riwayat tepat satu commit `WRITE` (v0), 11.033 baris. Tanpa `--muat-ulang`, skrip berhenti dengan kode 2 kalau tabel sudah ada |
| Parquet | `python parquet/muat_raw.py --muat-ulang` | Folder dihapus lalu ditulis ulang, 11.033 baris |
| Redis | `python redis/loader.py` | Semua kunci `glc:v0:*` dan `glc:current` dihapus (UNLINK) lalu ditulis ulang. Hitungan tetap 11.035 kunci |

Kalau CSV mentah tidak ada di HDFS, pemuat Delta berhenti sebelum menghapus tabel. Catatan uji muat ulang ada di `docs/bukti/muat_ulang_delta_hari4.log` dan `docs/bukti/muat_ulang_redis.log`.

## Kalau isi HDFS hilang

HDFS tidak memakai volume (D15). Isinya hilang pada `docker compose down` dan juga pada `docker compose stop` lalu `start`, karena NameNode memformat ulang direktorinya setiap dinyalakan.
Gejalanya: `datanode` berstatus `Exited (0)` dan `/glc` kosong. Pulihkan dengan:

```
docker compose down
docker compose up -d
python scripts/salin_ke_hdfs.py
```

lalu ulangi langkah 3. Redis tetap aman karena datanya ada di volume `redis_data`. Hindari `docker compose stop` dan `start`. Rinciannya ada di `docker/README.md`.

## Isi repositori

```
docker-compose.yml, docker/   konfigurasi lingkungan (Project Lead). Lihat docker/README.md
docs/          kontrak teknis, kontrak round-trip, angka acuan, versi, keputusan, gate, bukti, progres harian
common/        kolom.py dan config.py (kontrak), baca_csv.py (opsi baca dan tulis CSV), spark.py (SparkSession)
data/raw/      CSV sumber (jangan diedit). data/acuan/ berisi hash per baris sebagai acuan
delta/         Storage Engineer B: muat_raw.py, baca_keluar.py, catatan.md
parquet/       Performance Analyst: muat_raw.py, baca_keluar.py
redis/         Storage Engineer A: loader.py, ekspor.py, kunci.md
benchmark/     Performance Analyst: cek_roundtrip.py, uji_asap.py
scripts/       Data Collection Engineer: hash_acuan.py, telusur_ekspor.py, profil_csv.py, salin_ke_hdfs.py
tests/         uji unit tanpa Spark dan tanpa Docker
exports/       hasil ekspor CSV tiap storage (tidak ikut Git)
logs/          log lokal (tidak ikut Git)
results/       kosong di UTS. Angka kinerja resmi baru masuk di UAS
```

## Mulai dari mana

| Kamu | Baca dulu |
|---|---|
| Semua anggota | `docs/kontrak-teknis.md`, `docs/pembagian-peran.md`, `docker/README.md`, `docs/struktur-penyimpanan.md` |
| Data Collection Engineer | `scripts/README.md`, `docs/angka-acuan.md`, `docs/data.md` |
| Storage Engineer A (Redis) | `redis/README.md`, `redis/kunci.md` |
| Storage Engineer B (Delta) | `delta/README.md`, `delta/catatan.md` |
| Performance Analyst | `parquet/README.md`, `benchmark/README.md`, `docs/kontrak-roundtrip.md` |

Rencana harian dan checklist ada di `docs/progres/hari-1.md` sampai `hari-5.md`. Syarat lulus UTS ada di `docs/gate-uts.md`.

## Aturan yang tidak boleh dilanggar

1. Isi sel CSV tidak boleh berubah di titik mana pun. Semua 31 kolom disimpan sebagai teks.
2. Semua skrip baca CSV memakai `common/baca_csv.py`.
3. Tidak ada angka kinerja resmi di `results/` pada UTS.
4. `VACUUM` tidak dijalankan pada tabel Delta.
5. Setiap orang commit hanya di folder miliknya. Perubahan di folder orang lain lewat pull request. Pengecualian yang dicatat ada di `docs/keputusan.md` (D19 dan D20).
6. Kalau ada selisih pada uji baca balik, catat di `docs/keputusan.md`. Jangan diperbaiki dengan membersihkan data.
