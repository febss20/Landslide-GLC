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

HDFS kini memakai volume `hdfs_namenode` dan `hdfs_datanode` (D31). Direktori `/data/name` hanya diformat ketika belum ada. Jangan menghapus volume atau memformat ulang NameNode yang berisi data. Catatan kehilangan data pada konfigurasi D15 tetap merupakan bukti historis, bukan perilaku konfigurasi baru.

Jika data hilang, periksa volume dan log sebelum melakukan pemulihan. Pemulihan CSV mentah memakai `python scripts/salin_ke_hdfs.py` dari komputer setelah mendapat izin Project Lead. Pemuatan ulang tabel UTS dan UAS dilakukan sesuai lingkup yang disetujui, bukan otomatis.

## Reproduksi UAS dari nol

Urutan di bawah mengikuti urutan kerja kartu UAS dan perintah yang tercatat di kepala setiap log `docs/bukti/uas/`. Seluruh langkah memakai lingkungan bawaan (`UAS_ROOT=/glc/uas`, `AGREGAT_ROOT=/glc/agregat`, `REDIS_DB_UAS=1`) dan tidak mengubah data UTS di `/glc/raw`, `/glc/delta/glc`, `/glc/parquet/glc_raw`, maupun Redis database 0.

Sebelum mulai, perhatikan empat aturan:

- Opsi `--catat` menambah baris ke berkas di `results/`. Untuk menjalankan ulang tanpa mengubah hasil resmi (misalnya latihan atau demo), hilangkan `--catat` dan pakai lingkungan terpisah, contohnya `docker compose exec -T -e UAS_ROOT=/glc/uas_demo -e AGREGAT_ROOT=/glc/agregat_demo -e REDIS_DB_UAS=3 spark python ...`.
- Container `dashboard` harus mati selama sesi benchmark: `docker compose --profile dashboard stop dashboard`.
- Pada Redis hanya pakai `FLUSHDB` dengan nomor database UAS (`redis-cli -n 1`), jangan `FLUSHALL`.
- Di Git Bash pada Windows, jalankan `export MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL="*"` lebih dulu. Tanpa itu Git Bash mengubah jalur seperti `/glc/uas` menjadi jalur Windows, sehingga skrip menolaknya ("UAS_ROOT harus jalur absolut di bawah /glc") dan perintah `hdfs dfs` gagal. PowerShell tidak membutuhkan langkah ini.

### 0. Prasyarat

Jalankan langkah 1 dan 2 pada bagian "Langkah dari nol" di atas: nyalakan layanan dengan `docker compose up -d --build`, lalu salin CSV mentah ke HDFS dengan `python scripts/salin_ke_hdfs.py`. Data HDFS bertahan antar-restart karena volume `hdfs_namenode` dan `hdfs_datanode` (D31).

Selain Docker, beberapa skrip dijalankan dengan Python di komputer karena memakai perintah `docker` atau hanya membaca berkas: `scripts/salin_ke_hdfs.py`, `scripts/salin_skenario_ke_hdfs.py`, `benchmark/docker_stats.py`, `redis/pemulihan.py`, pemeriksa `--periksa`, `benchmark/ringkas.py`, `benchmark/nilai_hipotesis.py`, dan `benchmark/periksa_uas.py`. Semuanya cukup memakai pustaka standar, kecuali `analitik/grafik.py` yang membutuhkan `matplotlib` (`python -m pip install matplotlib`).

### 1. Cleaning S1 (T1)

```
docker compose exec -T spark python scripts/bersihkan.py --log docs/bukti/uas/T1_s1.log
docker compose exec -T spark python -m unittest tests.test_bersihkan
```

Hasilnya `data/generated/s1.csv`, 11.033 baris dengan 23 kolom bersih. Berkas tidak ikut Git. Tanpa `--muat-ulang`, keluaran yang sudah ada ditolak dengan kode 2. Opsi `--muat-ulang` mengganti berkas hanya setelah semua pemeriksaan lulus. Nilai teks tidak dipangkas. Kolom kosong tetap null, negara dan sumber belum dikoreksi pada T1.

### 2. Generator S2 sampai S4 dan salin ke HDFS (T2, T3a)

Generator menerima satu skenario per perintah (`s2`, `s3`, atau `s4`) dan membaca `data/generated/s1.csv`. Ulangi pasangan perintah generator dan pemeriksa untuk `s3` dan `s4`:

```
docker compose exec -T spark python scripts/data/generate.py --skenario s2 --log docs/bukti/uas/T2_s2.log
docker compose exec -T spark python scripts/data/periksa_skenario.py --skenario s2 --log docs/bukti/uas/T2_s2.log
python scripts/salin_skenario_ke_hdfs.py --skenario semua --log docs/bukti/uas/T3a_semua.log
```

Penyalinan dijalankan dari komputer karena memakai `docker compose exec namenode`. Skrip membandingkan SHA-256 dan ukuran keempat CSV skenario dengan salinan di HDFS.

### 3. Muat Delta dan Parquet v0 serta pemantauan M1 (T3b, T3c, L1, U1)

Ulangi untuk `s1`, `s4`, `s2`, lalu `s3` (contoh untuk `s1`):

```
python benchmark/docker_stats.py --sesi L1_delta_s1 --mulai --log docs/bukti/uas/M1_l1.log
docker compose exec -T spark python delta/muat_skenario.py --skenario s1 --ulangan 3 --catat --log docs/bukti/uas/T3b_s1.log
python benchmark/docker_stats.py --sesi L1_delta_s1 --berhenti --log docs/bukti/uas/M1_l1.log
python benchmark/docker_stats.py --sesi L1_parquet_s1 --mulai --log docs/bukti/uas/M1_l1.log
docker compose exec -T spark python parquet/muat_skenario.py --skenario s1 --ulangan 3 --catat --log docs/bukti/uas/T3c_s1.log
python benchmark/docker_stats.py --sesi L1_parquet_s1 --berhenti --log docs/bukti/uas/M1_l1.log
docker compose exec -T spark python benchmark/ukuran.py --skenario s1 --storage delta --tahap v0 --catat --log docs/bukti/uas/U1_v0.log
docker compose exec -T spark python benchmark/ukuran.py --skenario s1 --storage parquet --tahap v0 --catat --log docs/bukti/uas/U1_v0.log
```

### 4. Benchmark Q4 v0 dan bukti pemrosesan paralel Spark (Q4, P02)

Q4 v0 diukur sebelum revisi, saat Delta dan Parquet masih berisi v0. Untuk setiap skenario dan storage, jalankan pengukuran hangat, lalu tiga pengukuran dingin dengan `docker compose restart spark` sebelum setiap ulangan dingin (contoh untuk `s1` Delta, catat sesi M1 `Q4_v0_s1`):

```
docker compose exec -T spark python benchmark/q4.py --skenario s1 --storage delta --versi v0 --cache hangat --catat --log docs/bukti/uas/Q4_v0_s1.log
docker compose restart spark
docker compose exec -T spark python benchmark/q4.py --skenario s1 --storage delta --versi v0 --cache dingin --ulangan-ke 1 --catat --log docs/bukti/uas/Q4_v0_s1.log
docker compose exec -T spark python benchmark/q4.py --skenario s4 --storage delta --versi v0 --bukti-p02 --log docs/bukti/uas/pemrosesan_spark.log
python benchmark/q4.py --periksa results/q4.csv --versi-wajib v0 --log docs/bukti/uas/Q4_v0_periksa.log
```

Ulangi baris restart dan dingin untuk `--ulangan-ke 2` dan `3`. Opsi `--bukti-p02` menyimpan rencana fisik, job, dan stage Spark ke `docs/bukti/uas/pemrosesan/` dan tidak menulis ke `results/`.

### 5. Agregasi v0 dan muat Redis v0 (T5, T6, L1, U1)

Agregasi v0 harus selesai lebih dulu karena muat Redis S1 membaca kunci agregat dari `/glc/agregat`. Untuk L1, kosongkan database UAS sebelum setiap skenario supaya muat dimulai dari keadaan kosong:

```
docker compose exec -T spark python analitik/agregat.py --versi v0 --log docs/bukti/uas/T5_v0.log
docker compose exec -T spark python analitik/cek_agregat.py --versi v0 --log docs/bukti/uas/T5_cek_v0.log
docker compose exec -T spark python analitik/agregat.py --versi v0 --skenario s4 --tanpa-simpan-hdfs --dir-csv /app/logs/t5_s4_uji --log docs/bukti/uas/T5_v0_k5_s4.log
docker compose exec -T spark python analitik/cek_agregat.py --versi v0 --dir-hasil /app/results/analitik --banding-dir /app/logs/t5_s4_uji --log docs/bukti/uas/T5_v0_k5_s4.log
docker compose exec -T redis redis-cli -n 1 FLUSHDB
docker compose exec -T spark python redis/muat_uas.py --skenario s1 --versi 0 --agregat --jadikan-aktif --ulangan 3 --catat --log docs/bukti/uas/T6_s1_v0.log
docker compose exec -T redis redis-cli -n 1 FLUSHDB
docker compose exec -T spark python redis/muat_uas.py --skenario s4 --versi 0 --ulangan 3 --catat --log docs/bukti/uas/T6_s4_v0.log
```

Baris ketiga dan keempat adalah uji K5: agregat v0 dari S4 dengan filter baris asli ditulis ke folder uji di `logs/`, lalu dibandingkan dengan agregat S1 dan harus identik. Uji ini wajib selesai sebelum langkah 8, karena sesudah agregasi v5 berkas `results/analitik/` juga memuat baris v5 dan perbandingannya pasti gagal. Ulangi dua baris terakhir untuk `s2` dan `s3`. Dengan `--catat`, skrip menulis waktu muat ke `results/load.csv` dan `used_memory` ke `results/ukuran.csv`. Pantau tiap muat dengan sesi M1 `L1_redis_s{n}_v0`.

### 6. Revisi R1 sampai R5, salinan Parquet v2, dan Q5 (T4a, T4b, T4c, Q5, U1)

Kerjakan `s1` lebih dulu karena R1 pada `s2` sampai `s4` membaca hasil R1 `s1`. Daftar putaran untuk skrip Delta dan Parquet ditulis dengan koma tanpa spasi (`r1,r2`), atau `semua`. Salinan manual Parquet wajib dibuat tepat sesudah R2 dan sebelum R3. Ulangi untuk `s2` sampai `s4` (contoh untuk `s1`):

```
docker compose exec -T spark python scripts/data/revisi.py --skenario s1 --putaran semua --varian tersebar --cek-deterministik --log docs/bukti/uas/T4a_s1.log
docker compose exec -T spark python scripts/data/revisi.py --skenario s1 --putaran semua --varian terkumpul --log docs/bukti/uas/T4a_s1_terkumpul.log
docker compose exec -T spark python delta/revisi.py --skenario s1 --putaran semua --varian tersebar --tabel utama --catat --log docs/bukti/uas/T4b_s1.log
docker compose exec -T spark python parquet/revisi.py --skenario s1 --putaran r1,r2 --varian tersebar --tabel utama --catat --log docs/bukti/uas/T4c_s1_r1_r2.log
docker compose exec -T spark python parquet/salin_versi.py --skenario s1 --catat --log docs/bukti/uas/Q6_salin_s1.log
docker compose exec -T spark python parquet/revisi.py --skenario s1 --putaran r3,r4,r5 --varian tersebar --tabel utama --catat --log docs/bukti/uas/T4c_s1.log
docker compose exec -T spark python delta/muat_skenario.py --skenario s1 --tujuan q5_terkumpul --log docs/bukti/uas/Q5_terkumpul_siapkan_s1.log
docker compose exec -T spark python parquet/muat_skenario.py --skenario s1 --tujuan q5_terkumpul --log docs/bukti/uas/Q5_terkumpul_siapkan_s1.log
docker compose exec -T spark python delta/revisi.py --skenario s1 --putaran semua --varian terkumpul --tabel q5_terkumpul --catat --log docs/bukti/uas/Q5_terkumpul_delta_s1.log
docker compose exec -T spark python parquet/revisi.py --skenario s1 --putaran semua --varian terkumpul --tabel q5_terkumpul --catat --log docs/bukti/uas/Q5_terkumpul_parquet_s1.log
docker compose exec -T namenode hdfs dfs -rm -r -skipTrash /glc/uas/s1/q5_terkumpul
```

Pada tabel utama, `--catat` menulis biaya revisi ke `results/q5.csv` dan ukuran tiap tahap `r1` sampai `r5` ke `results/ukuran.csv`. Varian terkumpul berjalan di tabel sementara `q5_terkumpul` sehingga tabel utama tetap berakhir di v5. Tabel sementara itu harus dimuat dulu dari CSV v0 tanpa `--catat` (dua baris `muat_skenario.py`), karena tanpa itu revisi berhenti dengan "Tabel Delta tidak ditemukan". Revisi Parquet terkumpul membandingkan hasilnya dengan tabel Delta sementara, jadi jalur `q5_terkumpul` baru dihapus setelah kedua revisi selesai. Di lingkungan lain, ganti `/glc/uas` pada perintah hapus dengan nilai `UAS_ROOT`. Log revisi ditulis dengan mode tambah, dan pemeriksa menolak log yang masih memuat baris `GAGAL`, jadi hapus log Q5 terkumpul dari percobaan yang gagal sebelum mengulang. Setelah keempat skenario selesai, periksa dokumen revisi dengan `docker compose exec -T spark python scripts/data/revisi.py --periksa-dokumen --log docs/bukti/uas/T4a_dokumen.log`.

### 7. Time travel Q6 (Q6)

Ulangi untuk `s1` sampai `s4` (contoh untuk `s1`). Pengukuran dingin memakai `--ulangan-ke 1` sampai `3`, masing-masing sesudah `docker compose restart spark`:

```
docker compose exec -T spark python delta/time_travel.py --skenario s1 --cache hangat --catat --log docs/bukti/uas/Q6_delta_s1.log
docker compose exec -T spark python parquet/time_travel.py --skenario s1 --cache hangat --catat --log docs/bukti/uas/Q6_parquet_s1.log
docker compose restart spark
docker compose exec -T spark python delta/time_travel.py --skenario s1 --cache dingin --ulangan-ke 1 --catat --log docs/bukti/uas/Q6_delta_s1.log
docker compose exec -T spark python parquet/time_travel.py --skenario s1 --cache dingin --ulangan-ke 1 --catat --log docs/bukti/uas/Q6_parquet_s1.log
```

Setelah keempat skenario selesai, periksa kelengkapan `results/q6.csv` (104 baris, hasil Delta sama dengan Parquet):

```
python benchmark/periksa_uas.py --cek C47 --log docs/bukti/uas/Q6_periksa.log
```

### 8. Agregasi v5 dan grafik statis (T5, A1 sampai B4)

```
docker compose exec -T spark python analitik/agregat.py --versi v5 --log docs/bukti/uas/T5_v5.log
docker compose exec -T spark python analitik/cek_agregat.py --versi semua --log docs/bukti/uas/T5_cek_semua.log
python analitik/grafik.py --versi otomatis
```

### 9. Muat Redis v5, benchmark Q1 sampai Q3 dan Q4 v5 (T6, Q1 sampai Q4, L1, U1)

Redis dipakai bergantian per skenario. Untuk setiap skenario (`s4`, `s2`, `s3`, `s1`), kosongkan database UAS, muat v5, lalu ukur Q1 sampai Q3 di ketiga storage dengan sesi M1 `Q13_s{n}` (contoh untuk `s4`):

```
docker compose exec -T redis redis-cli -n 1 FLUSHDB
docker compose exec -T spark python redis/muat_uas.py --skenario s4 --versi 5 --ulangan 3 --catat --log docs/bukti/uas/T6_s4_v5.log
docker compose exec -T spark python benchmark/q1_q3.py --skenario s4 --storage redis --cache hangat --catat --log docs/bukti/uas/Q13_s4.log
docker compose exec -T spark python benchmark/q1_q3.py --skenario s4 --storage delta --cache hangat --catat --log docs/bukti/uas/Q13_s4.log
docker compose exec -T spark python benchmark/q1_q3.py --skenario s4 --storage parquet --cache hangat --catat --log docs/bukti/uas/Q13_s4.log
docker compose restart spark
docker compose exec -T spark python benchmark/q1_q3.py --skenario s4 --storage delta --cache dingin --ulangan-ke 1 --catat --log docs/bukti/uas/Q13_s4.log
```

Ulangi pengukuran dingin untuk Delta dan Parquet dengan `--ulangan-ke 1` sampai `3`, masing-masing sesudah restart Spark. Q4 v5 diukur dengan perintah langkah 4 memakai `--versi v5` dan log `Q4_v5_s{n}.log`. Setelah semua skenario selesai, periksa kelengkapan hasil:

```
python benchmark/q1_q3.py --periksa results/q1_q3.csv --log docs/bukti/uas/Q13_periksa.log
python benchmark/q4.py --periksa results/q4.csv --versi-wajib semua --log docs/bukti/uas/Q4_periksa_semua.log
python benchmark/ukuran.py --periksa results/ukuran.csv --tahap-wajib semua --log docs/bukti/uas/U1_akhir_periksa.log
```

Ringkasan persentil dan penilaian hipotesis baru dihitung di akhir langkah 11, karena H1 sampai H5 juga membaca `results/pemulihan.csv` dan `results/konkurensi.csv`.

### 10. Menjalankan dashboard Streamlit (T7, D1 sampai D5)

Muat S1 v0 dan v5 beserta kunci agregat ke Redis database 1, lalu nyalakan layanan `dashboard` melalui profil compose:

```
docker compose exec -T redis redis-cli -n 1 FLUSHDB
docker compose exec -T spark python redis/muat_uas.py --skenario s1 --versi 0 --agregat --log docs/bukti/uas/T6_s1_v0_dashboard.log
docker compose exec -T spark python redis/muat_uas.py --skenario s1 --versi 5 --agregat --jadikan-aktif --log docs/bukti/uas/T6_s1_v5_dashboard.log
docker compose --profile dashboard up -d --build dashboard
```

Buka `http://localhost:8501` di browser untuk melihat lima halaman (`Ringkasan`, `Negara`, `Pola dan keterkaitan`, `Pelaporan`, `Versi data`) dengan pemilih versi `v0` dan `v5` di sidebar. Jalankan uji AppTest di container `dashboard` beserta uji gagal D2, simpan keluarannya ke log bukti, lalu matikan kembali layanan sebelum menjalankan benchmark apa pun (contoh untuk Git Bash):

```
L=docs/bukti/uas/D2_D5_dashboard.log
echo "# Perintah docker compose --profile dashboard exec -T dashboard python -m unittest tests.test_dashboard -v" > $L
docker compose --profile dashboard exec -T dashboard python -m unittest tests.test_dashboard -v >> $L 2>&1
echo "# Uji gagal D2 (HSET glc:v0:country:ID jumlah 354 -> harus GAGAL, kode keluar=1)" >> $L
docker compose exec -T redis redis-cli -n 1 HSET glc:v0:country:ID jumlah 354
docker compose --profile dashboard exec -T dashboard python -m unittest tests.test_dashboard.UjiDashboardD2.test_d2_k1_k2_k3_v0 >> $L 2>&1
echo "# Pemulihan D2 (HSET glc:v0:country:ID jumlah 355 -> harus LULUS, kode keluar=0)" >> $L
docker compose exec -T redis redis-cli -n 1 HSET glc:v0:country:ID jumlah 355
docker compose --profile dashboard exec -T dashboard python -m unittest tests.test_dashboard.UjiDashboardD2.test_d2_k1_k2_k3_v0 >> $L 2>&1
echo "KESIMPULAN D2_D5: LULUS" >> $L
docker compose --profile dashboard stop dashboard
```

Baris `KESIMPULAN D2_D5: LULUS` hanya boleh ditulis bila uji pertama berakhir `OK`, uji gagal berakhir `FAILED`, dan uji pemulihan berakhir `OK`. Bila salah satu tidak sesuai, tulis `KESIMPULAN D2_D5: GAGAL`. Pemeriksa C70 sampai C76 dan DOC04 membaca log ini.

### 11. Kartu cadangan (G1, P1, K1), ringkasan, dan hipotesis (H)

G1 bekerja hanya di tabel sementara `s2/g1` dan tidak menyentuh tabel utama. Untuk setiap storage (`delta`, lalu `parquet`), siapkan tabel, jalankan penulisan di latar, pantau HDFS sampai berkas `part-` baru muncul, hentikan paksa, lalu periksa dan bersihkan:

```
docker compose exec -T spark python delta/gagal_tulis.py --storage delta --tahap siapkan --log docs/bukti/uas/G1_gagal_tulis.log
docker compose exec -d spark python delta/gagal_tulis.py --storage delta --tahap tulis
docker compose exec -T spark pkill -9 -f gagal_tulis.py
docker compose exec -T spark python delta/gagal_tulis.py --storage delta --tahap periksa --log docs/bukti/uas/G1_gagal_tulis.log
docker compose exec -T spark python delta/gagal_tulis.py --storage delta --tahap bersihkan --log docs/bukti/uas/G1_gagal_tulis.log
```

Sesaat setelah `pkill`, tambahkan baris bukti ke log dengan format `# KILL_DELTA waktu_utc=<waktu UTC> part_baru_sebelum_kill=<jumlah> job_selesai_sebelum_kill=False` (untuk Parquet memakai `KILL_PARQUET`). Pemeriksa G1 membaca baris ini, dan nilainya hanya sah bila berkas `part-` baru sudah ada sebelum kill.

P1 dijalankan dari komputer untuk setiap skenario `s1` sampai `s4`, dengan jenis `bangun-ulang` lalu `kill`. K1 memakai skenario S4 v5 yang sudah dimuat di Redis:

```
python redis/pemulihan.py --skenario s1 --jenis bangun-ulang --catat --log docs/bukti/uas/P1_pemulihan.log
python redis/pemulihan.py --skenario s1 --jenis kill --catat --log docs/bukti/uas/P1_pemulihan.log
python redis/pemulihan.py --periksa results/pemulihan.csv --log docs/bukti/uas/P1_periksa.log
docker compose exec -T spark python benchmark/konkurensi.py --skenario s4 --storage redis --klien 1 10 50 --durasi 60 --catat --log docs/bukti/uas/K1_redis.log
docker compose exec -T spark python benchmark/konkurensi.py --skenario s4 --storage delta --klien 1 10 50 --durasi 60 --catat --log docs/bukti/uas/K1_delta.log
docker compose exec -T spark python benchmark/konkurensi.py --skenario s4 --storage parquet --klien 1 10 50 --durasi 60 --catat --log docs/bukti/uas/K1_parquet.log
python benchmark/konkurensi.py --periksa results/konkurensi.csv --log docs/bukti/uas/K1_periksa.log
```

Setelah P1 dan K1 selesai, hitung persentil dan penilaian hipotesis:

```
python benchmark/ringkas.py --log docs/bukti/uas/H_ringkas.log
python benchmark/nilai_hipotesis.py --log docs/bukti/uas/H_hipotesis.log
```

P1 mengosongkan dan mengisi ulang Redis database UAS dengan skenario yang diuji. Bila dashboard akan dibuka lagi, ulangi tiga baris pertama langkah 10.

Setelah P1 dan K1, isi Redis database 1 tidak lagi berupa muatan dashboard. Ulangi langkah 10 sebelum membuka dashboard.

### 12. Pemeriksaan otomatis (V)

```
python benchmark/periksa_uas.py --minggu 2 --log docs/bukti/uas/V_minggu2.log
python benchmark/periksa_uas.py --data --log docs/bukti/uas/V_data.log
python benchmark/periksa_uas.py --paket --log docs/bukti/uas/V_paket.log
python benchmark/periksa_uas.py --ketat --log docs/bukti/uas/V_ketat.log
```

Mode `--minggu 2` memeriksa kelengkapan implementasi inti (`C01` sampai `C99`, termasuk `C80` sampai `C82` bila berkas cadangan ada), `--data` ikut memeriksa tabel HDFS dan kunci Redis, sedangkan `--paket` memeriksa dokumentasi D33 (`DOC01` sampai `DOC06`) dan melaporkan `BELUM TERBUKTI` secara jujur bila tinjauan manusia atau media eksternal belum selesai. DOC06 mencocokkan ukuran dan SHA-256 berkas `results/` dengan manifest di `docs/paket-pengumpulan-uas.md`. Pada pengulangan dari nol, angka waktu pasti berbeda sehingga DOC06 gagal sampai manifest diperbarui. Hal ini wajar, karena manifest mengunci hasil resmi yang dikumpulkan.

## Isi repositori

```
docker-compose.yml, docker/   konfigurasi lingkungan (Project Lead). Lihat docker/README.md
docs/          kontrak teknis, kontrak round-trip, angka acuan, versi, keputusan, gate, bukti, progres harian
common/        kolom.py dan config.py (kontrak), baca_csv.py (opsi baca dan tulis CSV), spark.py (SparkSession)
data/raw/      CSV sumber (jangan diedit). data/acuan/ berisi hash per baris sebagai acuan
delta/         Storage Engineer B: muat_raw.py, baca_keluar.py, muat_skenario.py, revisi.py, time_travel.py, gagal_tulis.py, catatan.md
parquet/       Performance Analyst: muat_raw.py, baca_keluar.py, muat_skenario.py, revisi.py, salin_versi.py, time_travel.py
redis/         Storage Engineer A: loader.py, ekspor.py, muat_uas.py, pemulihan.py, kunci.md
analitik/      Performance Analyst: agregat.py, cek_agregat.py, grafik.py
dashboard/     Storage Engineer A dan Performance Analyst: app.py, data.py, halaman/{ringkasan,negara,pola,pelaporan,versi}.py
benchmark/     Performance Analyst: cek_roundtrip.py, uji_asap.py, catat.py, docker_stats.py, ukuran.py, q1_q3.py, q4.py, konkurensi.py, ringkas.py, nilai_hipotesis.py, periksa_penutupan.py, periksa_uas.py
scripts/       Data Collection Engineer: hash_acuan.py, telusur_ekspor.py, profil_csv.py, salin_ke_hdfs.py, bersihkan.py, salin_skenario_ke_hdfs.py, data/{generate.py,revisi.py}
tests/         uji unit dan kontrak (lihat tests/README.md)
exports/       hasil ekspor CSV tiap storage (tidak ikut Git)
logs/          log lokal (tidak ikut Git)
results/       kosong di UTS; berisi berkas hasil resmi UAS sesuai kontrak bagian 2.4 (`load.csv`, `ukuran.csv`, `q1_q3.csv`, `q4.csv`, `q5.csv`, `q6.csv`, `ringkasan.csv`, `hipotesis.md`, `analitik/`, `docker_stats/`, serta cadangan `gagal_tulis.md`, `pemulihan.csv`, `konkurensi.csv`)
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
