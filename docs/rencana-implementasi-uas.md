# Rencana implementasi UAS

Kelompok 5 Kelas D, Tugas 2 Big Data, Studi Kasus 1 (NASA Global Landslide Catalog). Ditulis Project Lead, 13 November 2026.

Dokumen ini menurunkan tab GDocs "Rencana dan Progres UAS" (versi 13 November 2026 setelah disunting Project Lead) dan keputusan D1 sampai D29 menjadi spesifikasi kerja yang bisa dikodekan dan diperiksa. Kalau dokumen ini berbeda dengan keputusan bernomor di `docs/keputusan.md`, keputusan yang benar dan dokumen ini diperbaiki. Usulan U1 sampai U15 (bagian 0.4) sudah disahkan sebagai D30 pada 13 November 2026. Label U1 sampai U15 dipertahankan di dokumen sebagai rujukan ke butir D30.

Istilah yang dipakai:

Revisi pelaksanaan 20 November 2026 mengikuti D31, D32, dan D33. Penyesuaian D33 bersumber dari materi 7 sampai 13 dan transkrip 19 November, dirinci di `docs/rencana-penyesuaian-uas-19-11-2026.md`. Revisi repo ini belum disinkronkan ke GDocs atas arahan Project Lead. Target paket dokumentasi adalah 30 November, bukan tanggal presentasi yang sudah pasti. Jika tenggat kartu lama berbeda dengan jadwal pemulihan bagian 6, bagian 6 yang dipakai tanpa menghapus riwayat target awal.

| Istilah | Arti |
|---|---|
| Kartu | Satu tugas dengan pemilik, berkas, langkah, dan kriteria terima (bagian 3) |
| Kriteria terima | Pemeriksaan bernomor yang hasilnya LULUS atau GAGAL lewat perintah atau isi berkas |
| Uji gagal | Kerusakan buatan yang wajib membuat kriteria terima GAGAL. Membuktikan pemeriksaan tidak terlalu longgar |
| Skenario | S1 (1x, 11.033 baris), S2 (10x), S3 (50x), S4 (100x). Rancangan bagian 3 |
| Versi | Nomor versi tabel Delta per skenario. v0 muatan awal, v1 sampai v5 hasil R1 sampai R5 |
| Baris asli | Baris dengan `is_synthetic` bernilai false. Di setiap skenario jumlahnya 11.033 |
| Perkiraan | Angka durasi atau ukuran yang belum diukur. Selalu ditulis dengan kata "perkiraan" |

## 0. Cara memakai dokumen

### 0.1 Sebagai cadangan

1. Kartu dinyatakan terlambat menurut tanda di bagian 9.
2. Pengganti pada tabel bagian 1.2, atau Project Lead bila pengganti tidak bisa, mengerjakan kartu itu dari spesifikasinya di bagian 3.
3. Pastikan semua kartu prasyaratnya berstatus Diterima (bagian 7).
4. Kerjakan langkah implementasi persis seperti tertulis. Antarmuka (nama berkas, argumen, kolom keluaran) tidak boleh diubah karena dipakai kartu lain.
5. Jalankan semua kriteria terima dan uji gagal kartu itu, lalu simpan keluarannya ke log bukti (bagian 2.6).
6. Catat pengambilalihan sebagai keputusan baru menurut bagian 9 sebelum menggabungkan ke `main`.

### 0.2 Sebagai alat ukur

1. Setiap pull request menyebut kode kartu yang dikerjakannya.
2. Peninjau menjalankan perintah kriteria terima kartu itu, bukan membaca kode saja. Supaya `results/` di folder kerja peninjau tidak tercampur, branch pull request diperiksa di folder kerja terpisah: `git worktree add ../nilai-<kode> <branch>`.
3. Angka isi data (jumlah baris, himpunan `event_id`, baris koreksi, total korban, isi agregat, jumlah kunci Redis) harus sama persis dengan angka acuan di kartu dan Lampiran B. Angka yang ditulis "diisi dari hasil" harus bisa dihasilkan ulang dengan perintah yang sama.
4. Hasil tiap kriteria ditulis di komentar pull request sebagai `K1 LULUS`, `K2 GAGAL (alasan)`, dan seterusnya.
5. Nilai akhir kartu ditentukan dengan rubrik bagian 7. Setelah `benchmark/periksa_uas.py` (bagian 8) tersedia, pemeriksa itu menjadi alat ukur utama dan pemeriksaan manual hanya untuk kriteria yang belum terotomasi.

### 0.3 Status dokumen dan pengubahannya

Dokumen ini dipegang Project Lead. Perubahan antarmuka, jalur, atau format `results/` dicatat di `docs/keputusan.md` dan diterapkan di dokumen ini. Perubahan kecil (salah ketik, perintah yang keliru) cukup lewat pull request. Kalau pelaksanaan sebuah kartu menemukan spesifikasi yang salah atau tidak bisa dijalankan, pelaksana melapor ke Project Lead, dan dokumen ini diperbaiki lebih dulu sebelum kodenya diubah.

### 0.4 Usulan yang disahkan sebagai D30

Butir di bawah ini semula ditulis sebagai usulan karena belum ada keputusan bernomor. Project Lead mengesahkan semuanya sebagai D30 pada 13 November 2026, sebelum kartu minggu 1 dimulai. Tab GDocs Rencana dan Progres UAS disesuaikan pada hari yang sama.

| No | Usulan | Bagian |
|---|---|---|
| U1 | Skema data bersih 23 kolom dan konstanta `KOLOM_BERSIH` di `common/kolom.py` | 2.1 |
| U2 | Aturan `event_id` salinan dan pergeseran tanggal mengikuti prototipe, dengan masukan data bersih S1. Pembulatan koordinat mengikuti koreksi D32 | 2.2 |
| U3 | Jalur HDFS `/glc/uas/s{n}/` dan `/glc/agregat/` | 2.3 |
| U4 | Kolom dan satuan berkas `results/` | 2.4 |
| U5 | Kunci Redis UAS memakai database 1, field ringkas, dan format nilai kubus | 2.5 |
| U6 | Aturan pasti R1 sampai R5, termasuk pemilihan baris dan nilai pengganti | 3.T4a |
| U7 | Varian Q5 terkumpul memakai satu tahun (2010), bukan satu negara | 3.Q5 dan bagian 13 |
| U8 | Ambang H1 sampai H5 yang masih berupa kata (mendekati, jauh di bawah, hitungan menit) | 5 |
| U9 | Layanan `dashboard` di `docker-compose.yml` dengan profil `dashboard` | 3.T0 |
| U10 | Zona waktu sesi Spark UTC (`spark.sql.session.timeZone`) | 2.1 |
| U11 | Folder baru `analitik/` (pemilik Performance Analyst) dan `dashboard/` (pemilik Storage Engineer A) | 1.3 |
| U12 | Aturan pengambilalihan bagian 9, sebagai pengecualian D12 | 9 |
| U13 | Percobaan volume HDFS selama paling lama dua jam di T0, sebagai peninjauan D15. Kalau gagal, D15 tetap dan jalur bangun ulang bagian 10.2 dipakai | 3.T0 dan 10 |
| U14 | Variabel lingkungan `UAS_ROOT`, `AGREGAT_ROOT`, dan `REDIS_DB_UAS` di `common/config.py` untuk menjalankan lingkungan uji terpisah tanpa menimpa data utama | 2.3, 3.T0 |
| U15 | Angka kinerja resmi hanya dari komputer Project Lead (`docs/mesin.md`) | 4 |

## 1. Gambaran alur

Pemetaan sembilan tahap lifecycle, 5V, pengguna, ukuran keberhasilan, dan tata kelola ada di `docs/lifecycle-uas.md` (D33). Setiap tahap harus menunjuk bukti atau ditandai belum terbukti. Testbed memakai satu host dan Spark lokal. Tidak ada klaim pengujian komputasi antarmesin atau ketahanan terhadap partisi jaringan.

### 1.1 Tahap

Seluruh pemrosesan berjalan sebagai batch di Spark (tab UAS bagian C). Urutannya:

| Tahap | Isi | Masukan | Keluaran |
|---|---|---|---|
| 1 Cleaning | Ubah tipe dan turunkan `tahun` dan `bulan` dari CSV mentah | `/glc/raw/Global_Landslide_Catalog_Export_rows.csv` | `data/generated/s1.csv` (23 kolom) |
| 2 Generator | Salin baris asli k kali untuk S2 sampai S4 | `data/generated/s1.csv` | `data/generated/s2.csv`, `s3.csv`, `s4.csv`, lalu disalin ke HDFS |
| 3 Muat v0 | Tulis Delta dan Parquet per skenario, partisi `tahun` | `/glc/uas/s{n}/csv/data.csv` | `/glc/uas/s{n}/delta` (v0), `/glc/uas/s{n}/parquet` |
| 4 Revisi | R1 sampai R5, MERGE di Delta dan tulis ulang partisi di Parquet | Tabel v0 dan tabel koreksi | Delta v1 sampai v5, Parquet setara v5, `docs/hasil-revisi.md` |
| 5 Agregasi | Tabel agregat A1 sampai B4 dari baris asli S1, versi v0 dan v5 | `/glc/uas/s1/delta` | `/glc/agregat/{kode}`, `results/analitik/{kode}.csv` |
| 6 Muat Redis | Kunci ringkas per versi dan kunci agregat | Delta per skenario dan tabel agregat | Kunci `glc:v{n}:*` di Redis database 1 |
| 7 Dashboard | Streamlit berfilter, hanya membaca Redis | Redis database 1 | Lima halaman di port 8501 |
| Benchmark | L1, Q1 sampai Q6, U1, M1, cadangan G1, P1, K1 | Tabel dan kunci di atas | Berkas di `results/` |

### 1.2 Daftar kartu

| Kode | Kartu | Pemilik | Pengganti | Minggu | Prasyarat |
|---|---|---|---|---|---|
| T0 | Persiapan lingkungan UAS | Project Lead | Performance Analyst | 1 | Tidak ada |
| T1 | Cleaning S1 | Data Collection Engineer | Storage Engineer A | 1 | T0 |
| T2 | Generator S2 sampai S4 | Data Collection Engineer | Storage Engineer A | 1 | T1 |
| T3a | Salin skenario ke HDFS | Data Collection Engineer | Storage Engineer A | 1 | T2 |
| T3b | Muat v0 Delta (dengan L1 Delta) | Storage Engineer B | Performance Analyst | 1 | T3a |
| T3c | Muat v0 Parquet (dengan L1 Parquet) | Performance Analyst | Storage Engineer B | 1 | T3a |
| T4a | Tabel koreksi R1 sampai R5 | Data Collection Engineer | Storage Engineer A | 2 | T3b |
| T4b | Revisi Delta lewat MERGE | Storage Engineer B | Performance Analyst | 2 | T4a |
| T4c | Revisi Parquet lewat tulis ulang partisi | Performance Analyst | Storage Engineer B | 2 | T4a |
| T5 | Agregasi analitik | Performance Analyst | Storage Engineer B | 1 (v0) dan 2 (v5) | T3b, T4b |
| T6 | Muat Redis UAS (dengan L1 Redis) | Storage Engineer A | Storage Engineer B | 1 (S4 v0) dan 2 | T3b, T5 |
| T7 | Kerangka dashboard | Storage Engineer A | Storage Engineer B | 1 | T0, T6 |
| D1 sampai D5 | Lima halaman dashboard | Lihat kartu | Lihat kartu | 1 dan 2 | T7, T5 |
| A1 sampai A5, B1 sampai B4 | Pertanyaan analitik | Lihat kartu | Lihat kartu | 1 dan 2 | T5 |
| L1 | Rekap waktu muat | Performance Analyst | Storage Engineer B | 1 | T3b, T3c, T6 |
| Q1 sampai Q3 | Lookup, top-N, ringkasan negara | Storage Engineer A (Redis), Performance Analyst (Delta, Parquet) | Storage Engineer B | 2 | T4b, T4c, T6 |
| Q4 | Agregasi tahun dan kategori | Performance Analyst | Storage Engineer B | 1 (v0) dan 2 (v5) | T3b, T3c, T4b, T4c |
| Q5 | Biaya koreksi | Storage Engineer B (Delta), Performance Analyst (Parquet) | Saling menggantikan | 2 | T4a |
| Q6 | Time travel dan selisih | Storage Engineer B | Performance Analyst | 2 | T4b, T4c |
| U1 | Ukuran disk dan memori Redis | Performance Analyst | Storage Engineer B | 1 dan 2 | T3b, T3c, T6 |
| M1 | Pemakaian CPU dan RAM | Storage Engineer A | Storage Engineer B | 1 sampai 2 | T0 |
| G1 | Gagal tulis (cadangan 1) | Storage Engineer B | Performance Analyst | 3 | Semua uji inti |
| P1 | Pemulihan Redis (cadangan 2) | Storage Engineer A | Storage Engineer B | 3 | G1 |
| K1 | Konkurensi (cadangan 3) | Performance Analyst | Storage Engineer B | 3 | P1 |
| H | Ringkasan hasil dan penilaian H1 sampai H5 | Performance Analyst | Storage Engineer B | 3 | Semua uji inti |
| V | Pemeriksa otomatis `benchmark/periksa_uas.py` | Performance Analyst | Project Lead | 2 | T0 |

Pengganti mengikuti Tabel 4 tab Pembagian Peran (Data Collection Engineer digantikan Storage Engineer A, Storage Engineer A digantikan Storage Engineer B, Storage Engineer B digantikan Performance Analyst, Performance Analyst digantikan Storage Engineer B, Project Lead digantikan Performance Analyst). Kalau pengganti juga tidak bisa, Project Lead mengambil alih menurut bagian 9.

### 1.3 Folder dan kepemilikan

Aturan README nomor 5 tetap berlaku: setiap orang commit hanya di folder miliknya, perubahan di folder lain lewat pull request.

| Folder | Pemilik | Berkas baru UAS |
|---|---|---|
| `common/` | Project Lead (`kolom.py`, `config.py`), Data Collection Engineer (`baca_csv.py`), Storage Engineer B (`spark.py`) | `KOLOM_BERSIH`, konstanta jalur UAS, `baca_csv_bersih`, zona waktu UTC |
| `scripts/` | Data Collection Engineer | `scripts/bersihkan.py`, `scripts/data/generate.py` (disesuaikan), `scripts/salin_skenario_ke_hdfs.py`, `scripts/data/revisi.py` |
| `delta/` | Storage Engineer B | `delta/muat_skenario.py`, `delta/revisi.py`, `delta/time_travel.py`, `delta/gagal_tulis.py` |
| `parquet/` | Performance Analyst | `parquet/muat_skenario.py`, `parquet/revisi.py`, `parquet/salin_versi.py` |
| `redis/` | Storage Engineer A | `redis/muat_uas.py`, `redis/kunci_uas.md`, `redis/pemulihan.py` |
| `analitik/` (baru, usulan U11) | Performance Analyst | `analitik/agregat.py`, `analitik/cek_agregat.py`, `analitik/grafik.py`. B2 dan B4 ditulis Data Collection Engineer lewat pull request |
| `dashboard/` (baru, usulan U11) | Storage Engineer A | `dashboard/app.py`, `dashboard/data.py`, `dashboard/halaman/*.py`. Halaman Ringkasan, Pola dan keterkaitan, dan Pelaporan ditulis Performance Analyst lewat pull request |
| `benchmark/` | Performance Analyst | `catat.py`, `q1_q3.py`, `q4.py`, `q6.py`, `ukuran.py`, `docker_stats.py`, `konkurensi.py`, `ringkas.py`, `nilai_hipotesis.py`, `periksa_uas.py` |
| `docker-compose.yml`, `docker/` | Project Lead | Layanan `dashboard`, `docker/dashboard/Dockerfile` |
| `results/` | Diisi skrip, bukan tangan | Lihat bagian 2.4 |

### 1.4 Ketergantungan dan jalur kritis

```mermaid
graph TD
  T0[T0 persiapan] --> T1[T1 cleaning]
  T1 --> T2[T2 generator]
  T2 --> T3a[T3a salin ke HDFS]
  T3a --> T3b[T3b muat Delta v0]
  T3a --> T3c[T3c muat Parquet v0]
  T3b --> T6v0[T6 Redis S4 v0, ukur memori]
  T3b --> Q4v0[Q4 v0]
  T3c --> Q4v0
  T3b --> T5v0[T5 agregat v0]
  T3b --> T4a[T4a tabel koreksi]
  T4a --> T4b[T4b MERGE Delta, Q5 Delta]
  T4a --> T4c[T4c tulis ulang Parquet, Q5 Parquet]
  T4b --> Q6[Q6 time travel]
  T4c --> Q6
  T4b --> T5v5[T5 agregat v5]
  T5v0 --> T6[T6 Redis S1 v0 dan v5]
  T5v5 --> T6
  T6 --> T7[T7 dan D1 sampai D5 dashboard]
  T4b --> Q13[Q1 sampai Q3 dan Q4 v5]
  T4c --> Q13
  T6 --> Q13
  Q13 --> H[H ringkasan dan H1 sampai H5]
  Q6 --> H
  H --> G1[G1] --> P1[P1] --> K1[K1]
```

Jalur kritis menuju presentasi (asumsi paling cepat 30 November 2026, tab UAS bagian H): T0, T1, T2, T3a, T3b, T4a, T4b, Q6 dan Q1 sampai Q3, lalu H. Setiap hari keterlambatan di jalur ini menggeser presentasi atau memotong cadangan. T3c, T4c, T5, T6, dan dashboard berjalan sejajar dan punya kelonggaran sekitar dua hari (perkiraan).

## 2. Kontrak bersama UAS

Kontrak UTS (`docs/kontrak-teknis.md`, `docs/kontrak-roundtrip.md`) tetap berlaku untuk data UTS di `/glc/raw`, `/glc/delta/glc`, `/glc/parquet/glc_raw`, dan Redis database 0. Bagian ini menambah kontrak untuk data UAS dan tidak mengubah yang lama.

### 2.1 Skema data bersih (usulan U1)

Kolom mengikuti Rancangan bagian 6 ditambah `bulan` (tab UAS Tabel 4). Urutan kolom di bawah adalah urutan di CSV skenario, di tabel Delta, dan di Parquet. Konstanta `KOLOM_BERSIH` di `common/kolom.py` memuat urutan ini.

| No | Kolom | Tipe | Null boleh | Asal dan aturan | Kosong di S1 v0 |
|---|---|---|---|---|---|
| 1 | `event_id` | bigint | Tidak | `event_id` asli. Salinan: aturan 2.2 | 0 |
| 2 | `event_date` | timestamp | Tidak | `to_timestamp(event_date, "MM/dd/yyyy hh:mm:ss a")`, zona waktu sesi UTC (U10) | 0 |
| 3 | `tahun` | int | Tidak | `year(event_date)`. Kolom partisi | 0 |
| 4 | `bulan` | int | Tidak | `month(event_date)` | 0 |
| 5 | `event_title` | string | Ya | Tetap teks | 0 |
| 6 | `event_description` | string | Ya | Tetap teks, tidak masuk Redis | 862 |
| 7 | `landslide_category` | string | Ya | Tetap teks, `unknown` dibiarkan | 1 |
| 8 | `landslide_trigger` | string | Ya | Tetap teks | 23 |
| 9 | `landslide_size` | string | Ya | Tetap teks | 9 |
| 10 | `landslide_setting` | string | Ya | Tetap teks | 69 |
| 11 | `fatality_count` | int | Ya | `cast(... as int)`, kosong tetap null | 1.385 |
| 12 | `injury_count` | int | Ya | `cast(... as int)`, kosong tetap null | 5.674 |
| 13 | `country_name` | string | Ya | Kosong hanya diisi lewat R1 | 1.562 |
| 14 | `country_code` | string | Ya | Kosong hanya diisi lewat R1 | 1.562 |
| 15 | `admin_division_name` | string | Ya | Tetap teks | 1.637 |
| 16 | `location_accuracy` | string | Ya | Tetap teks | 2 |
| 17 | `latitude` | double | Tidak | `cast(... as double)` | 0 |
| 18 | `longitude` | double | Tidak | `cast(... as double)` | 0 |
| 19 | `storm_name` | string | Ya | Tetap teks | 10.456 |
| 20 | `source_name` | string | Tidak | Tetap teks | 0 |
| 21 | `event_import_source` | string | Ya | `test` hanya diganti lewat R2 | 1.563 |
| 22 | `is_synthetic` | boolean | Tidak | false untuk baris asli | 0 |
| 23 | `source_event_id` | bigint | Tidak | Sama dengan `event_id` untuk baris asli | 0 |

Aturan bersama:

- Kosong berarti null (sejalan dengan D4). String kosong tidak boleh muncul di kolom teks setelah cleaning.
- Format teks di CSV skenario: timestamp `yyyy-MM-dd HH:mm:ss`, boolean `true` atau `false`, double apa adanya dari Spark, null sebagai sel kosong.
- CSV skenario ditulis dengan header, `quote` dan `escape` `"`, UTF-8, akhir baris LF. `event_title` dan `event_description` bisa berisi baris baru, jadi pembacaan wajib `multiLine` true seperti UTS.
- Pembacaan CSV skenario hanya lewat `baca_csv_bersih(spark, jalur)` di `common/baca_csv.py` dengan skema bertipe dan `mode` FAILFAST. Kolom yang tidak ada di skema 23 kolom harus menggagalkan baca.
- Sesi Spark memakai `spark.sql.session.timeZone=UTC` (U10). Tanpa itu jam pada `event_date` bisa bergeser mengikuti zona waktu container dan epoch di Redis ikut bergeser.

### 2.2 event_id salinan, is_synthetic, dan source_event_id

Sudah diputuskan di D16 dan Rancangan bagian 3. Rinciannya (U2 untuk butir yang belum tertulis):

| Butir | Aturan | Status |
|---|---|---|
| `event_id` salinan | `event_id asli + k x 1.000.000`, k dari 1 sampai faktor dikurangi 1. Baris asli k = 0 | D16 |
| Asal salinan | `source_event_id = event_id mod 1.000.000`, nomor salinan `event_id div 1.000.000` | Rancangan bagian 3 |
| `is_synthetic` | true untuk k lebih dari 0 | Rancangan bagian 3 |
| Tanggal salinan | Bulan acak 1 sampai 12 dan hari acak 1 sampai 28, tahun dan jam tetap. `bulan` dihitung ulang dari tanggal baru | U2, mengikuti `generate.py` |
| Koordinat salinan | Geser acak paling jauh 0,5 derajat. Longitude dibungkus ke rentang -180 sampai 180, latitude dipotong ke -90 sampai 90. Lima angka desimal. Jika pembulatan keluar dari batas pergeseran, pilih nilai lima desimal terdekat di dalam interval yang diizinkan. Jumlah dan urutan undian tetap | U2 dan D32 |
| Kolom lain | Sama dengan baris asal | Rancangan bagian 3 |
| Benih acak | `--seed 42`, satu urutan acak untuk seluruh berkas | U2 |

Jumlah baris: S1 11.033, S2 110.330, S3 551.650, S4 1.103.300 (Rancangan Tabel 5). `event_id` asli berkisar 1 sampai 11.221 (Lampiran B), jadi `event_id` terbesar di S4 adalah 99.011.221 dan muat di bigint.

### 2.3 Jalur (usulan U3)

Jalur UTS tidak diubah. Jalur UAS ditambahkan sebagai konstanta di `common/config.py`.

| Apa | Jalur |
|---|---|
| CSV bersih S1 dan skenario di komputer (tidak di-commit, `.gitignore` sudah memuat `data/generated/`) | `data/generated/s1.csv`, `s2.csv`, `s3.csv`, `s4.csv` |
| CSV skenario di HDFS | `hdfs://namenode:8020/glc/uas/s{n}/csv/data.csv` |
| Tabel Delta per skenario | `hdfs://namenode:8020/glc/uas/s{n}/delta` |
| Parquet per skenario | `hdfs://namenode:8020/glc/uas/s{n}/parquet` |
| Salinan manual Parquet sebelum R3 (Q6) | `hdfs://namenode:8020/glc/uas/s{n}/parquet_salinan_v2` |
| Tabel koreksi | `hdfs://namenode:8020/glc/uas/s{n}/koreksi/r{1..5}` (Parquet, bukan tabel uji) |
| Tabel sementara Q5 terkumpul | `hdfs://namenode:8020/glc/uas/s{n}/q5_terkumpul/delta` dan `/parquet` |
| Tabel sementara G1 | `hdfs://namenode:8020/glc/uas/s2/g1/delta` dan `/parquet` |
| Tabel agregat | `hdfs://namenode:8020/glc/agregat/{kode}` (Delta, kolom `versi` bernilai `v0` atau `v5`) |
| CSV agregat | `results/analitik/{kode}.csv` |
| Grafik statis | `results/analitik/grafik/{kode}.png` |

`{n}` ditulis dengan angka saja (`s1`, `s2`, `s3`, `s4`).

Awalan `/glc/uas`, `/glc/agregat`, dan nomor database Redis UAS bisa diganti lewat variabel lingkungan `UAS_ROOT`, `AGREGAT_ROOT`, dan `REDIS_DB_UAS` (U14). Dengan begitu satu lingkungan uji terpisah, misalnya untuk mencoba perubahan atau memeriksa pull request, bisa dijalankan tanpa menimpa data utama. Angka resmi dan log bukti di `main` selalu memakai nilai bawaan.

### 2.4 Berkas results (usulan U4)

Semua berkas CSV di `results/` ditulis lewat `benchmark/catat.py` (fungsi `tambah_baris(nama, baris)`), yang menulis header bila berkas baru dan menolak baris dengan kolom yang berbeda dari header. Waktu ditulis UTC ISO 8601 (`2026-11-20T10:15:00Z`). Milidetik dan detik ditulis dengan tiga angka desimal dan titik desimal.

| Berkas | Kolom | Isi per baris |
|---|---|---|
| `results/load.csv` | `waktu_utc,skenario,storage,versi_sumber,ulangan,baris,detik,baris_per_detik,catatan` | Satu kali muat. `versi_sumber` bernilai `csv` untuk Delta dan Parquet, `v0` atau `v5` untuk Redis |
| `results/q1_q3.csv` | `waktu_utc,skenario,storage,query,parameter,cache,ulangan,ms,baris_hasil` | Satu eksekusi. `query` bernilai `Q1`, `Q2g`, `Q2n`, `Q3`. `cache` bernilai `startup`, `pemanasan`, `hangat`, `dingin` |
| `results/q4.csv` | `waktu_utc,skenario,storage,versi,cache,ulangan,ms,baris_hasil` | Satu eksekusi Q4 |
| `results/q5.csv` | `waktu_utc,skenario,storage,putaran,varian,baris_koreksi,baris_diperbarui,file_ditambah,file_dihapus,detik` | Satu putaran. `varian` bernilai `tersebar` atau `terkumpul` |
| `results/q6.csv` | `waktu_utc,skenario,storage,versi_dibaca,cache,ulangan,ms,selisih_korban,baris_berubah,persiapan_detik,persiapan_byte` | Satu eksekusi. Kolom persiapan hanya terisi pada Parquet (salinan manual) |
| `results/ukuran.csv` | `waktu_utc,skenario,storage,tahap,byte_data,byte_log,byte_total,jumlah_file,jumlah_kunci,byte_csv_sumber,rasio_csv` | Satu pengukuran. `tahap` bernilai `v0`, `r1` sampai `r5`. Untuk Redis `byte_total` adalah `used_memory` dan `jumlah_kunci` dari `DBSIZE` |
| `results/docker_stats/{sesi}.csv` | `waktu_utc,sesi,container,cpu_persen,mem_byte,mem_batas_byte` | Satu sampel per container setiap 2 detik |
| `results/pemulihan.csv` | `waktu_utc,skenario,jenis,kunci_sebelum,kunci_sesudah,detik,used_memory` | Satu percobaan P1 |
| `results/konkurensi.csv` | `waktu_utc,skenario,storage,query,klien,durasi_detik,jumlah_query,qps,p50_ms,p95_ms` | Satu percobaan K1 |
| `results/gagal_tulis.md` | Bebas, dengan tabel jumlah baris sebelum dan sesudah | G1 |
| `results/ringkasan.csv` | `skenario,storage,query,versi,cache,n,p50_ms,p95_ms` | Dibuat `benchmark/ringkas.py` dari berkas mentah |
| `results/hipotesis.md` | Status H1 sampai H5 dengan angka pendukung | Dibuat `benchmark/nilai_hipotesis.py` |

Persentil memakai metode peringkat terdekat: nilai diurutkan naik, p-persentil adalah nilai ke `ceil(p/100 x n)`. Dengan 10 ulangan, p50 adalah nilai ke-5 dan p95 adalah nilai ke-10 (nilai terbesar). Keterbatasan ini ditulis di laporan.

Angka di `results/` hanya boleh berasal dari skrip. Berkas yang diedit tangan dinilai Ditolak (bagian 7).

### 2.5 Kunci Redis UAS (usulan U5)

Kunci UAS ditulis ke **Redis database 1** (`redis.Redis(db=1)`). Alasannya, awalan `glc:v0:` sudah dipakai kunci UTS di database 0 (`glc:v0:event:*`, `glc:v0:z:fatality`), dan pemuat UTS menghapus semua `glc:v0:*` saat muat ulang (D22). Tanpa pemisahan database, pemuat UTS dan pemuat UAS saling menghapus. Konstanta `REDIS_DB_UAS = 1` ditambahkan di `common/config.py`.

Nama kunci mengikuti tab UAS Tabel 6 dan Rancangan Tabel 9 (D23). Nilai kosong tidak disimpan sebagai field (sejalan dengan D4). `country_code` kosong ditulis `XX` (Rancangan bagian 6). Kategori dan pemicu kosong ditulis `kosong` di kunci agregat.

| Kunci | Tipe | Field dan nilai | Kartu |
|---|---|---|---|
| `glc:current` | STRING | Nomor versi aktif, misalnya `5` | T6 |
| `glc:v{n}:ev:{event_id}` | HASH | `tanggal` (`yyyy-MM-dd HH:mm:ss`), `tahun`, `kode`, `negara`, `kategori`, `pemicu`, `ukuran`, `korban`, `lat`, `lon`, `judul`. Field `judul` (dari `event_title`) adalah tambahan usulan untuk A4 | T6, Q1 |
| `glc:v{n}:top:fatal` | Sorted set | Anggota `event_id`, skor `fatality_count`. Hanya baris dengan korban terisi | T6, Q2 |
| `glc:v{n}:top:fatal:{kode}` | Sorted set | Sama, per negara | T6, Q2 |
| `glc:v{n}:country:{kode}` | HASH | `jumlah`, `korban` (jumlah korban terisi), `pemicu:{nilai}` untuk setiap pemicu | T6, Q3 |
| `glc:v{n}:recent:{kode}` | Sorted set | Anggota `event_id`, skor detik epoch UTC dari `event_date` | T6, Q3 |
| `glc:v{n}:kubus` | HASH | Field `tahun\|bulan\|kode\|kategori\|pemicu`, nilai `jumlah\|korban\|berkorban\|terisi` (empat bilangan bulat dipisah `\|`). Hanya baris asli | T5, T6 |
| `glc:v{n}:sumber:tahun` | HASH | Field tahun, nilai jumlah `source_name` berbeda. Hanya baris asli | T5, T6 |
| `glc:v{n}:akurasi` | HASH | Field `kode\|location_accuracy` (akurasi kosong ditulis `kosong`), nilai jumlah kejadian. Hanya baris asli | T5, T6 |
| `glc:selisih:v0:v5` | HASH | `baris_berubah`, `korban_v0`, `korban_v5`, `negara_kosong_v0`, `negara_kosong_v5`, `test_v0`, `test_v5`, `exact_v0`, `exact_v5`, `pemicu_unknown_v0`, `pemicu_unknown_v5` | T5, T6 |

Urutan baku untuk sorted set mengikuti perilaku Redis: skor turun, lalu anggota sebagai teks turun (perilaku `ZREVRANGE` pada skor yang sama). Query Spark yang dibandingkan dengan Redis wajib memakai urutan yang sama: `orderBy(desc(skor), desc(cast(event_id as string)))`. Pada S1 v0 tidak ada skor seri di batas 10 teratas (nilai ke-10 312, ke-11 280, Lampiran B), tetapi di S2 sampai S4 setiap skor muncul k kali sehingga seri pasti ada.

Muat ulang aman (sejalan dengan D22): pemuat menghapus kunci `glc:v{n}:*` milik versi yang sedang dimuat dengan `UNLINK` di awal, menulis semua kunci, memverifikasi, lalu menulis `glc:current` paling akhir dan hanya bila verifikasi lulus.

### 2.6 Log bukti

| Butir | Aturan |
|---|---|
| Lokasi | `docs/bukti/uas/{kode-kartu}_{skenario}.log`, misalnya `docs/bukti/uas/T3b_s4.log` |
| Kepala log | Baris berawalan `#` yang menyebut tanggal, peran yang menjalankan, komit `main` atau branch, dan perintah. Sama dengan pola `docs/bukti/uji_gate1_clone_baru.log` |
| Isi | Keluaran asli skrip. Pesan Ivy dan peringatan log Spark boleh dipangkas dan pemangkasannya ditulis di kepala log |
| Larangan | Log tidak boleh berisi angka kinerja resmi yang tidak ada di `results/`. Log tidak ditulis ke `results/` |
| Kesegaran | Log harus lebih baru dari komit terakhir kode yang menghasilkannya (pola pemeriksaan kesegaran `benchmark/periksa_penutupan.py`) |

## 3. Kartu tugas

Setiap kartu memakai susunan yang sama: identitas, berkas dan antarmuka, langkah, perintah, kriteria terima, uji gagal, kesalahan umum, dan perkiraan durasi. Perintah ditulis untuk dijalankan dari akar repositori, satu perintah per baris, sama seperti README. Perintah berawalan `docker compose exec -T spark` berjalan di container `spark`. Perintah tanpa awalan itu berjalan di komputer.

Semua skrip baru mengikuti pola skrip UTS:

- Mencetak hasil pemeriksaan sebagai baris `[ LULUS ]` atau `[ GAGAL ]` dan diakhiri `KESIMPULAN <nama>: LULUS` atau `GAGAL`.
- Kode keluar 0 bila semua lulus, 1 bila ada yang gagal, 2 bila ditolak karena keadaan awal tidak sesuai (misalnya tabel sudah ada).
- Opsi `--log <jalur>` menyalin keluaran ke log bukti dan menolak jalur di `results/`.
- Opsi `--catat` menulis angka ke `results/` lewat `benchmark/catat.py`. Tanpa `--catat`, skrip tidak menulis ke `results/`.
- Skrip yang menulis tabel aman diulang: tanpa `--muat-ulang` menolak menimpa, dengan `--muat-ulang` menghapus lalu menulis dari awal.

Kolom "Cek" pada kriteria terima menyebut nomor pemeriksaan di `benchmark/periksa_uas.py` (bagian 8). Kriteria tanpa nomor cek diperiksa manual.

### T0. Persiapan lingkungan UAS

Penyesuaian disetujui Project Lead pada 20 November 2026. T0 membuat kerangka `benchmark/periksa_uas.py` untuk C01 beserta uji unit dan halaman minimal `dashboard/app.py`. Kartu V melengkapi pemeriksa, sedangkan T7 melengkapi dashboard. Percobaan volume memakai stack terpisah dan data dummy. Percobaan telah disetujui dan volume diterapkan pada stack utama melalui D31. Streamlit 1.67.0 menjadi kandidat yang diuji dengan Python 3.11 sebelum dikunci. C01 memeriksa database efektif dari lingkungan. Nilai bawaan 1 juga wajib dibuktikan lewat proses terpisah tanpa override, sehingga lingkungan uji terpisah U14 tetap dapat diperiksa.

| Butir | Isi |
|---|---|
| Pemilik | Project Lead |
| Pengganti | Performance Analyst |
| Minggu | 1, mulai 16 November, tenggat 17 November 2026 |
| Prasyarat | Tag `uts-siap-uji` (sudah ada di komit `a93a290`) |

Berkas dan antarmuka:

| Berkas | Isi |
|---|---|
| `docs/keputusan.md` | Keputusan baru yang mengesahkan usulan U1 sampai U15 (bagian 0.4) |
| `docs/mesin.md` (baru) | Spesifikasi host: model laptop, CPU, RAM, disk, versi Windows, versi Docker Engine dan Compose, CPU dan memori VM WSL2. Diambil dari pengukuran demo UTS dan diperiksa ulang dengan `docker info` |
| `common/kolom.py` | `KOLOM_BERSIH` (23 nama kolom, urutan bagian 2.1), `JUMLAH_KOLOM_BERSIH = 23`, `FAKTOR_SKENARIO = {"s1": 1, "s2": 10, "s3": 50, "s4": 100}` |
| `common/config.py` | `UAS_ROOT` (bawaan `/glc/uas`), `AGREGAT_ROOT` (bawaan `/glc/agregat`), dan `REDIS_DB_UAS` (bawaan `1`), ketiganya bisa diganti lewat variabel lingkungan (U14, bagian 2.3). `jalur_skenario(n, bagian)` yang mengembalikan jalur bagian 2.3 di bawah `UAS_ROOT`, dan `RESULTS_DIR` |
| `common/spark.py` (pull request ke Storage Engineer B) | `.config("spark.sql.session.timeZone", "UTC")` |
| `docker-compose.yml`, `docker/dashboard/Dockerfile`, `docker/dashboard/requirements.txt` | Layanan `dashboard` dengan `profiles: ["dashboard"]`, batas `*batas` yang sama (D24), port `8501:8501`, folder repo dipasang read-only di `/app`, `REDIS_HOST=redis`, `REDIS_DB=1`. Layanan ini tidak ikut menyala pada `docker compose up -d` biasa |
| `docs/versi.md` | Baris baru untuk Streamlit dengan versi yang dikunci setelah diuji. Versi dipilih Project Lead saat T0 dan ditulis bersama bukti uji |
| `benchmark/catat.py` (pull request ke Performance Analyst) | `tambah_baris(nama, baris)` sesuai bagian 2.4 |

Langkah:

1. Sahkan usulan U1 sampai U15 sebagai satu keputusan baru di `docs/keputusan.md`.
2. Tulis `docs/mesin.md`.
3. Tambah konstanta di `common/kolom.py` dan `common/config.py`. Uji impor tanpa pyspark: `python -c "import common.kolom, common.config"`.
4. Ajukan pull request zona waktu ke `common/spark.py`.
5. Tambah layanan `dashboard`. Contoh potongan compose:

```yaml
  dashboard:
    <<: *batas
    profiles: ["dashboard"]
    build:
      context: .
      dockerfile: docker/dashboard/Dockerfile
    working_dir: /app
    command: ["streamlit", "run", "dashboard/app.py", "--server.port", "8501", "--server.address", "0.0.0.0"]
    environment:
      REDIS_HOST: redis
      REDIS_DB: "1"
    ports:
      - "8501:8501"
    volumes:
      - .:/app:ro
    depends_on:
      redis:
        condition: service_healthy
```

6. Percobaan volume HDFS (U13), paling lama dua jam: tambahkan volume bernama untuk direktori NameNode dan DataNode, lalu uji `docker compose stop`, `docker compose start`, dan `hdfs dfs -ls /glc`. Kalau isi `/glc` bertahan dan tidak ada masalah izin, catat sebagai keputusan yang menggantikan D15. Kalau gagal, kembalikan perubahan dan catat hasilnya.
7. Catat ruang bebas disk C dan D di `docs/mesin.md`.

Perintah:

```
python -c "print(len(__import__('common.kolom', fromlist=['x']).KOLOM_BERSIH), __import__('common.config', fromlist=['x']).REDIS_DB_UAS)"
docker compose up -d --build
docker compose --profile dashboard up -d --build dashboard
docker compose ps
docker compose --profile dashboard stop dashboard
```

Kriteria terima:

| No | Pemeriksaan | Perintah | Hasil yang diharapkan | Cek |
|---|---|---|---|---|
| 1 | Konstanta skema | Perintah pertama di atas | Mencetak `23 1` | C01 |
| 2 | Urutan `KOLOM_BERSIH` | `benchmark/periksa_uas.py --cek C01` | Sama persis dengan tabel bagian 2.1 | C01 |
| 3 | Dashboard tidak ikut menyala bawaan | `docker compose up -d` lalu `docker compose ps` | Hanya empat layanan UTS | Manual |
| 4 | Dashboard menyala dengan profil | Perintah ketiga, lalu buka `http://localhost:8501` | Halaman Streamlit tampil (isi boleh kosong pada T0) | Manual |
| 5 | Batas sumber daya sama | `docker inspect` pada lima container | `Memory` dan `NanoCpus` sama | C02 |
| 6 | `docs/mesin.md` lengkap | Baca berkas | Memuat semua butir pada tabel berkas di atas | C03 |
| 7 | Keputusan tercatat | `docs/keputusan.md` | Ada keputusan yang menyebut U1 sampai U15 | C03 |

Uji gagal: ubah sementara urutan dua nama di `KOLOM_BERSIH`, jalankan `benchmark/periksa_uas.py --cek C01`. Harus GAGAL.

Kesalahan umum: memasang `dashboard` tanpa profil sehingga ikut menyala saat benchmark. Memasang folder repo tanpa `:ro` sehingga dashboard bisa menulis ke repo. Lupa batas sumber daya pada layanan baru.

Perkiraan: kerja 4 sampai 6 jam, termasuk percobaan volume HDFS paling lama 2 jam.

### T1. Cleaning S1

| Butir | Isi |
|---|---|
| Pemilik | Data Collection Engineer |
| Pengganti | Storage Engineer A |
| Minggu | 1, mulai 16 November, tenggat 17 November 2026 |
| Prasyarat | T0 |

Berkas dan antarmuka:

| Berkas | Antarmuka |
|---|---|
| `common/baca_csv.py` | `SKEMA_BERSIH` (StructType 23 kolom, tipe bagian 2.1), `OPSI_BACA_BERSIH` (opsi UTS ditambah `timestampFormat` `yyyy-MM-dd HH:mm:ss`), `baca_csv_bersih(spark, jalur) -> DataFrame`, `bersihkan(df_mentah) -> DataFrame`, `tulis_csv_bersih(df, jalur_folder)` |
| `scripts/bersihkan.py` | `python scripts/bersihkan.py [--keluaran data/generated/s1.csv] [--log jalur]`. Membaca `RAW_CSV` lewat `baca_csv_mentah`, memanggil `bersihkan`, menulis satu berkas CSV 23 kolom |
| `tests/test_bersihkan.py` | Uji unit `bersihkan` dengan DataFrame kecil (butuh Spark, dijalankan di container seperti `tests/test_tulis_csv_ekspor.py`) |

Langkah:

1. Baca CSV mentah dengan `baca_csv_mentah` (opsi UTS tidak diubah).
2. Ubah string kosong menjadi null di semua kolom teks.
3. Ubah tipe sesuai bagian 2.1, turunkan `tahun` dan `bulan`, tambah `is_synthetic` false dan `source_event_id` sama dengan `event_id`.
4. Pilih 23 kolom dengan urutan `KOLOM_BERSIH`.
5. Pastikan tidak ada nilai yang hilang karena konversi: jumlah null sesudah konversi harus sama dengan jumlah kosong sebelum konversi untuk setiap kolom yang dikonversi.
6. Tulis dengan `coalesce(1)` ke folder sementara di `data/generated/`, lalu pindahkan satu berkas `part-*.csv` menjadi `data/generated/s1.csv` dan hapus folder sementara.

Potongan kode untuk bagian yang rawan salah:

```python
from pyspark.sql import functions as F

POLA_TANGGAL = "MM/dd/yyyy hh:mm:ss a"


def bersihkan(df):
    for k in df.columns:
        df = df.withColumn(k, F.when(F.col(k) == "", None).otherwise(F.col(k)))
    df = (df.withColumn("event_id", F.col("event_id").cast("bigint"))
            .withColumn("event_date", F.to_timestamp("event_date", POLA_TANGGAL))
            .withColumn("tahun", F.year("event_date"))
            .withColumn("bulan", F.month("event_date"))
            .withColumn("fatality_count", F.col("fatality_count").cast("int"))
            .withColumn("injury_count", F.col("injury_count").cast("int"))
            .withColumn("latitude", F.col("latitude").cast("double"))
            .withColumn("longitude", F.col("longitude").cast("double"))
            .withColumn("is_synthetic", F.lit(False))
            .withColumn("source_event_id", F.col("event_id")))
    return df.select(*KOLOM_BERSIH)
```

`cast` di Spark mengembalikan null tanpa pesan kalau teks tidak bisa diubah. Karena itu langkah 5 wajib. Pada CSV saat ini semua nilai terisi di kolom yang dikonversi bisa diubah (Lampiran B), jadi selisih null sebelum dan sesudah harus nol.

Perintah:

```
docker compose exec -T spark python scripts/bersihkan.py --log docs/bukti/uas/T1_s1.log
docker compose exec -T spark python -m unittest tests.test_bersihkan
```

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Jumlah baris `data/generated/s1.csv` (dibaca dengan modul `csv` Python) | 11.033 | C10 |
| 2 | Header | Sama persis dengan `KOLOM_BERSIH` | C10 |
| 3 | Himpunan `event_id` | Sama dengan himpunan `event_id` CSV mentah | C10 |
| 4 | `event_date` | 11.033 terisi, semua berpola `yyyy-MM-dd HH:mm:ss`. Baris `event_id` 684 bernilai `2008-08-01 00:00:00` (mentah `08/01/2008 12:00:00 AM`) | C10 |
| 5 | Jumlah per tahun | Sama dengan Lampiran B, 21 tahun, 2010 berisi 1.536 baris | C10 |
| 6 | Jumlah per bulan | Sama dengan Lampiran B, Juli 1.294 baris | C10 |
| 7 | Kosong per kolom | Sama dengan kolom "Kosong di S1 v0" bagian 2.1 | C10 |
| 8 | Korban | 9.648 terisi, total 31.061. Cedera 5.359 terisi | C10 |
| 9 | Kolom sintetis | `is_synthetic` false 11.033, `source_event_id` sama dengan `event_id` di semua baris | C10 |
| 10 | Isi teks tidak berubah | Untuk setiap kolom teks, nilai di `s1.csv` sama dengan nilai mentah pada `event_id` yang sama, termasuk 7 record multiline (955, 4713, 7148, 10276, 10568, 10799, 10979) | C11 |
| 11 | Uji unit | `tests.test_bersihkan` lulus | Manual |

Uji gagal: ubah sementara pola tanggal menjadi `MM/dd/yyyy HH:mm:ss` (jam 24). Baris dengan PM akan berubah jam atau menjadi null sehingga kriteria 4 GAGAL. Cara lain: hapus satu baris dari `s1.csv`, kriteria 1 dan 3 harus GAGAL.

Kesalahan umum: zona waktu sesi bukan UTC sehingga jam bergeser. `inferSchema` dipakai sehingga tipe tidak sesuai bagian 2.1. Menulis tanpa `coalesce(1)` sehingga ada banyak berkas. Kolom teks dipangkas spasinya (UTS melarang, UAS juga tidak meminta).

Perkiraan: kerja 4 sampai 6 jam. Jalan kurang dari 1 menit.

### T2. Generator S2 sampai S4

| Butir | Isi |
|---|---|
| Pemilik | Data Collection Engineer (skrip), Storage Engineer B (pemeriksaan bersama) |
| Pengganti | Storage Engineer A |
| Minggu | 1, mulai 17 November, tenggat 18 November 2026 |
| Prasyarat | T1 |

Berkas dan antarmuka:

| Berkas | Antarmuka |
|---|---|
| `scripts/data/generate.py` (disesuaikan, D18) | `python scripts/data/generate.py --skenario s2 [--seed 42] [--sumber data/generated/s1.csv] [--output data/generated/s2.csv]`. Faktor diambil dari `FAKTOR_SKENARIO` |
| `scripts/data/periksa_skenario.py` (baru) | `python scripts/data/periksa_skenario.py --skenario s2 [--log jalur]`. Memeriksa CSV skenario terhadap `s1.csv` dengan modul `csv` saja |
| `tests/test_hash_acuan.py` dan uji baru `tests/test_generate.py` | Uji unit tanpa Spark: rumus `event_id`, pergeseran tanggal dalam tahun yang sama, pembungkusan longitude, pemotongan latitude |

Langkah (penyesuaian dari prototipe):

1. Header masukan dan keluaran memakai `KOLOM_BERSIH`, bukan `KOLOM_ASLI`.
2. Tanggal salinan: pola `^(\d{4})-(\d{2})-(\d{2}) (.*)$`, tahun dan jam tetap, bulan dan hari diacak seperti prototipe. Kolom `bulan` diisi ulang dari bulan baru. Kolom `tahun` tidak berubah.
3. `is_synthetic` ditulis `true`, `source_event_id` diisi `event_id` asli.
4. Baris asli ditulis lebih dulu dan tidak diubah sedikit pun, lalu salinan k = 1 sampai faktor dikurangi 1.
5. Pemeriksaan invarian di akhir skrip tetap ada: jumlah baris, `event_id` unik, total korban sama dengan 31.061 dikali faktor.
6. Sesudah pembulatan koordinat, koreksi ke kisi lima desimal terdekat di dalam batas 0,5 derajat sesuai D32. Longitude diperiksa dengan jarak melingkar. Koreksi tidak mengambil undian baru.

Perintah:

```
docker compose exec -T spark python scripts/data/generate.py --skenario s2
docker compose exec -T spark python scripts/data/generate.py --skenario s3
docker compose exec -T spark python scripts/data/generate.py --skenario s4
docker compose exec -T spark python scripts/data/periksa_skenario.py --skenario s4 --log docs/bukti/uas/T2_s4.log
python -m unittest tests.test_generate
```

Kriteria terima, untuk setiap skenario dengan faktor f:

| No | Pemeriksaan | Hasil yang diharapkan (S2, S3, S4) | Cek |
|---|---|---|---|
| 1 | Jumlah baris | 11.033 x f: 110.330, 551.650, 1.103.300 | C12 |
| 2 | `event_id` unik | Sama dengan jumlah baris | C12 |
| 3 | Baris asli | 11.033 baris pertama identik byte dengan baris data `s1.csv` | C12 |
| 4 | Rumus salinan | Untuk setiap salinan, `event_id mod 1.000.000 = source_event_id` dan `event_id div 1.000.000` antara 1 dan f dikurangi 1 | C12 |
| 5 | `is_synthetic` | true pada 11.033 x (f dikurangi 1) baris | C12 |
| 6 | Total korban | 31.061 x f: 310.610, 1.553.050, 3.106.100 | C12 |
| 7 | Jumlah per tahun, per `country_code`, per `landslide_category` | Tepat f kali nilai S1 | C12 |
| 8 | Tanggal salinan | Tahun sama dengan baris asal, hari 1 sampai 28, `bulan` sama dengan bulan pada `event_date` | C12 |
| 9 | Koordinat | Latitude antara -90 dan 90, longitude antara -180 dan 180, selisih dengan baris asal paling jauh 0,5 derajat kecuali yang dibungkus | C12 |
| 10 | Kolom lain | Sama dengan baris asal | C12 |
| 11 | Ulang dengan benih sama | SHA-256 berkas sama pada dua kali jalan | Manual |

Uji gagal: jalankan generator dengan `--seed` sama tetapi ubah sementara rumus menjadi `event_id x 1.000 + k` (rumus lama yang ditolak D16). Kriteria 2 dan 4 harus GAGAL karena ada `event_id` yang bertabrakan.

Kesalahan umum: `bulan` tidak dihitung ulang sehingga A2 di skenario besar salah. Generator membaca `s1.csv` dengan `split(",")` sehingga record multiline rusak (harus modul `csv`). Hasil generator di-commit (dilarang, sudah ditolak `.gitignore`).

Perkiraan: kerja 3 sampai 4 jam. Jalan S4 sekitar 2 sampai 5 menit dan berkas S4 sekitar 700 sampai 900 MB (perkiraan linear dari ukuran `s1.csv`, Rancangan Tabel 5 menyebut sekitar 850 MB untuk 31 kolom).

### T3a. Salin skenario ke HDFS

| Butir | Isi |
|---|---|
| Pemilik | Data Collection Engineer |
| Pengganti | Storage Engineer A |
| Minggu | 1, tenggat 18 November 2026 |
| Prasyarat | T2 |

Berkas dan antarmuka: `scripts/salin_skenario_ke_hdfs.py --skenario s1|s2|s3|s4|semua [--log jalur]`. Dijalankan di komputer seperti `scripts/salin_ke_hdfs.py`, karena memakai `docker compose exec namenode`. NameNode sudah memasang `./data` sebagai `/input` (read-only), jadi sumbernya `/input/generated/s{n}.csv`.

Langkah: buat direktori `/glc/uas/s{n}/csv`, `hdfs dfs -put -f` berkas ke `data.csv`, lalu bandingkan SHA-256 berkas lokal dengan hasil `hdfs dfs -cat ... | sha256sum` di container NameNode.

Perintah:

```
python scripts/salin_skenario_ke_hdfs.py --skenario semua --log docs/bukti/uas/T3a.log
```

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Empat berkas ada di HDFS | `/glc/uas/s1/csv/data.csv` sampai `s4` | C13 |
| 2 | SHA-256 | Sama dengan berkas di `data/generated/` untuk keempatnya | C13 |
| 3 | Ukuran | Sama dengan berkas lokal dalam byte | C13 |

Uji gagal: ubah satu byte di salinan HDFS (tulis ulang dengan berkas berbeda), skrip harus melaporkan SHA-256 berbeda dan berkode keluar 1.

Kesalahan umum: menyalin dari container `spark` (perintah `docker` tidak ada di sana). Memakai `hdfs dfs -put` tanpa `-f` lalu mengira berkas lama sudah diganti.

Perkiraan: kerja 1 jam. Jalan S4 sekitar 1 sampai 3 menit (perkiraan).

### T3b. Muat v0 Delta per skenario

| Butir | Isi |
|---|---|
| Pemilik | Storage Engineer B |
| Pengganti | Performance Analyst |
| Minggu | 1, mulai 18 November, tenggat 20 November 2026. S4 dimuat lebih dulu setelah S1 (tab UAS Tabel 2 butir Urutan) |
| Prasyarat | T3a |

Berkas dan antarmuka: `delta/muat_skenario.py --skenario s{n} [--muat-ulang] [--ulangan 3] [--catat] [--log jalur]`. Membaca `/glc/uas/s{n}/csv/data.csv` lewat `baca_csv_bersih`, menulis `/glc/uas/s{n}/delta` dengan `partitionBy("tahun")` dan mode `errorifexists`. `--ulangan 3` mengulang muat tiga kali (hapus lalu tulis) untuk L1, dan tabel akhir tetap satu commit.

Langkah:

1. Tolak berjalan kalau tabel sudah ada dan `--muat-ulang` tidak diberikan (kode keluar 2).
2. Periksa CSV sumber ada sebelum menghapus apa pun (pelajaran `delta/muat_raw.py` hari 4).
3. Ukur waktu dari awal baca sampai commit selesai dengan `time.perf_counter()`. Hitung baris dengan `df.count()` setelah tulis, di luar waktu yang diukur.
4. Dengan `--catat`, tulis satu baris `results/load.csv` per ulangan: `storage=delta`, `versi_sumber=csv`.
5. Jalankan pemeriksaan kriteria di bawah dan cetak `[ LULUS ]` atau `[ GAGAL ]`.

Perintah:

```
docker compose exec -T spark python delta/muat_skenario.py --skenario s1 --ulangan 3 --catat --log docs/bukti/uas/T3b_s1.log
docker compose exec -T spark python delta/muat_skenario.py --skenario s4 --ulangan 3 --catat --log docs/bukti/uas/T3b_s4.log
docker compose exec -T spark python delta/muat_skenario.py --skenario s2 --ulangan 3 --catat --log docs/bukti/uas/T3b_s2.log
docker compose exec -T spark python delta/muat_skenario.py --skenario s3 --ulangan 3 --catat --log docs/bukti/uas/T3b_s3.log
```

Kriteria terima, untuk setiap skenario dengan faktor f:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Jumlah baris | 11.033 x f | C20 |
| 2 | Riwayat | Tepat satu commit, versi 0, operasi `WRITE` | C20 |
| 3 | Skema | 23 kolom, nama dan tipe sesuai bagian 2.1 | C20 |
| 4 | Partisi | 21 nilai `tahun` | C20 |
| 5 | Isi sama dengan CSV | `exceptAll` dua arah antara tabel dan `baca_csv_bersih` atas CSV sumber, keduanya 0 baris | C21 |
| 6 | Baris asli | `is_synthetic = false` 11.033 baris, total korban baris asli 31.061 | C20 |
| 7 | Total korban | 31.061 x f | C20 |
| 8 | Replikasi | `hdfs fsck /glc/uas/s{n}/delta` tanpa blok under-replicated (D25) | C22 |
| 9 | L1 tercatat | `results/load.csv` berisi 3 baris `delta` untuk skenario itu, `baris` sama dengan kriteria 1, `detik` lebih dari 0 | C40 |

Uji gagal: muat dari salinan CSV yang satu barisnya dihapus (`--sumber` ke berkas uji di HDFS). Kriteria 1 dan 5 harus GAGAL. Jalankan dua kali tanpa `--muat-ulang`, jalan kedua harus berkode keluar 2.

Kesalahan umum: memakai `mode("overwrite")` pada tabel yang sudah ada sehingga muncul commit kedua. Mengukur waktu termasuk `count()`. Membaca CSV dengan `baca_csv_mentah` (31 kolom teks) padahal UAS memakai skema bersih.

Perkiraan: kerja 3 sampai 4 jam. Jalan S1 sekitar 30 detik per ulangan (muat Delta UTS 32 detik termasuk startup Spark, `docs/bukti/uji_gate1_clone_baru.log`). S4 beberapa menit per ulangan (perkiraan, diisi dari hasil).

### T3c. Muat v0 Parquet per skenario

| Butir | Isi |
|---|---|
| Pemilik | Performance Analyst |
| Pengganti | Storage Engineer B |
| Minggu | 1, mulai 18 November, tenggat 20 November 2026 |
| Prasyarat | T3a |

Berkas dan antarmuka: `parquet/muat_skenario.py --skenario s{n} [--muat-ulang] [--ulangan 3] [--catat] [--log jalur]`. Sama dengan T3b tetapi menulis Parquet Snappy ke `/glc/uas/s{n}/parquet`.

Langkah: sama dengan T3b langkah 1 sampai 5, dengan `storage=parquet`. Opsi baca harus lewat `baca_csv_bersih` yang sama dengan Delta (syarat keadilan Rancangan bagian 7).

Perintah:

```
docker compose exec -T spark python parquet/muat_skenario.py --skenario s1 --ulangan 3 --catat --log docs/bukti/uas/T3c_s1.log
docker compose exec -T spark python parquet/muat_skenario.py --skenario s4 --ulangan 3 --catat --log docs/bukti/uas/T3c_s4.log
docker compose exec -T spark python parquet/muat_skenario.py --skenario s2 --ulangan 3 --catat --log docs/bukti/uas/T3c_s2.log
docker compose exec -T spark python parquet/muat_skenario.py --skenario s3 --ulangan 3 --catat --log docs/bukti/uas/T3c_s3.log
```

Kriteria terima: kriteria 1, 3, 4, 5, 6, 7, 8, 9 T3b berlaku untuk Parquet (Cek C23), ditambah:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 10 | Sama dengan Delta v0 | `exceptAll` dua arah antara Parquet dan Delta `versionAsOf 0`, keduanya 0 baris | C24 |
| 11 | Satu bacaan bersama | `parquet/muat_skenario.py` dan `delta/muat_skenario.py` memanggil `baca_csv_bersih` dan tidak membaca CSV langsung | C24 |

Uji gagal: sama dengan T3b. Tambahan: tulis sementara Parquet dengan satu baris diubah, kriteria 10 harus GAGAL.

Kesalahan umum: Parquet ditulis dengan kompresi berbeda dari Delta (keduanya harus Snappy, bawaan Spark). Partisi tidak sama dengan Delta.

Perkiraan: kerja 2 sampai 3 jam. Jalan S1 sekitar 15 detik per ulangan (muat Parquet UTS 15 detik, log gate 1).

### T4a. Tabel koreksi R1 sampai R5 (usulan U6)

| Butir | Isi |
|---|---|
| Pemilik | Data Collection Engineer |
| Pengganti | Storage Engineer A |
| Minggu | 2, mulai 23 November, tenggat 24 November 2026 |
| Prasyarat | T3b (Delta v0 semua skenario) |

Berkas dan antarmuka:

| Berkas | Antarmuka |
|---|---|
| `scripts/data/revisi.py` | `python scripts/data/revisi.py --skenario s{n} --putaran r1\|r2\|r3\|r4\|r5\|semua [--varian tersebar\|terkumpul] [--log jalur]`. Membaca Delta `versionAsOf 0` skenario itu dan menulis tabel koreksi Parquet ke `/glc/uas/s{n}/koreksi/r{i}` (varian terkumpul ke `/glc/uas/s{n}/koreksi_terkumpul/r{i}`) |
| `docs/hasil-revisi.md` | Tabel jumlah baris koreksi per skenario dan putaran, aturan tiap putaran, dan contoh 3 baris sebelum dan sesudah per putaran |

Skema tabel koreksi: `event_id`, `tahun`, lalu hanya kolom yang diubah putaran itu dengan nilai barunya. `tahun` wajib ada karena Parquet menulis ulang per partisi dan Delta memakai daftar tahun untuk memangkas file.

Aturan tiap putaran. Semua koreksi dihitung dari v0. Hasilnya sama dengan menghitung dari versi sebelumnya karena tidak ada dua putaran yang mengubah kolom yang sama.

| Putaran | Baris terpilih | Nilai baru | Jenis |
|---|---|---|---|
| R1 | S1: baris asli dengan `country_code` null yang punya kejadian lain bernegara dalam jarak haversine paling jauh 100 km (jari-jari bumi 6.371,0088 km). Seri jarak dipecah dengan `event_id` terkecil. S2 sampai S4: salinan dari baris yang terpilih di S1 (lewat `source_event_id`) | `country_code` dan `country_name` dari kejadian terdekat itu | Data nyata (Rancangan Tabel 6) |
| R2 | `event_import_source = 'test'` | `glc` | Data nyata |
| R3 | N = bulat(jumlah baris x 1%) | `latitude` ditambah 0,001 (dikurangi 0,001 bila melewati 90), `longitude` ditambah 0,001 (dikurangi bila melewati 180), `location_accuracy = 'exact'` | Simulasi |
| R4 | N = bulat(jumlah baris x 5%) | `fatality_count` ditambah 1 bila terisi, menjadi 0 bila null. Aturan sama untuk `injury_count` | Simulasi |
| R5 | N = bulat(jumlah baris x 10%) | `landslide_trigger` menjadi `rain` bila `unknown`, selain itu menjadi `unknown`. `landslide_size` menjadi `medium` bila `unknown`, selain itu menjadi `unknown` | Simulasi |

Pembulatan memakai `int(jumlah x persen / 100 + 0,5)`. Fungsi `round` Python membulatkan ke genap dan memberi 5.516 untuk S2 R4, jadi tidak dipakai.

Pemilihan baris R3 sampai R5 harus deterministik:

```python
from pyspark.sql import functions as F

BENIH = {"r3": 3, "r4": 4, "r5": 5}


def pilih(df, putaran, persen, varian):
    total = df.count()
    n = int(total * persen / 100 + 0.5)
    sumber = df.filter(F.col("tahun") == 2010) if varian == "terkumpul" else df
    return (sumber.withColumn("h", F.xxhash64(F.col("event_id"), F.lit(BENIH[putaran])))
                  .orderBy("h", "event_id")
                  .limit(n)
                  .drop("h"))
```

R1 di S1 bisa dihitung dengan `crossJoin` antara 1.562 baris tanpa negara dan 9.471 baris bernegara (sekitar 14,8 juta pasangan):

```python
R_BUMI = 6371.0088
a = kosong.select("event_id", "tahun", F.radians("latitude").alias("la1"), F.radians("longitude").alias("lo1"))
b = bernegara.select(F.col("event_id").alias("eid2"), "country_code", "country_name",
                     F.radians("latitude").alias("la2"), F.radians("longitude").alias("lo2"))
h = (F.sin((F.col("la2") - F.col("la1")) / 2) ** 2
     + F.cos("la1") * F.cos("la2") * F.sin((F.col("lo2") - F.col("lo1")) / 2) ** 2)
pasangan = a.crossJoin(b).withColumn("km", 2 * R_BUMI * F.asin(F.sqrt(h)))
w = Window.partitionBy("event_id").orderBy("km", "eid2")
r1 = (pasangan.withColumn("urut", F.row_number().over(w)).filter("urut = 1")
              .filter(F.col("km") <= 100).select("event_id", "tahun", "country_code", "country_name"))
```

Perintah:

```
docker compose exec -T spark python scripts/data/revisi.py --skenario s1 --putaran semua --log docs/bukti/uas/T4a_s1.log
docker compose exec -T spark python scripts/data/revisi.py --skenario s4 --putaran semua --log docs/bukti/uas/T4a_s4.log
docker compose exec -T spark python scripts/data/revisi.py --skenario s4 --putaran semua --varian terkumpul
```

S1 harus dijalankan lebih dulu karena R1 di S2 sampai S4 membaca hasil R1 S1.

Kriteria terima:

| No | Pemeriksaan | S1 | S2 | S3 | S4 | Cek |
|---|---|---|---|---|---|---|
| 1 | Baris R1 | 1.508 | 15.080 | 75.400 | 150.800 | C30 |
| 2 | Baris R2 | 90 | 900 | 4.500 | 9.000 | C30 |
| 3 | Baris R3 | 110 | 1.103 | 5.517 | 11.033 | C30 |
| 4 | Baris R4 | 552 | 5.517 | 27.583 | 55.165 | C30 |
| 5 | Baris R5 | 1.103 | 11.033 | 55.165 | 110.330 | C30 |
| 6 | R1 S1: negara pengisi terbanyak | US 613, IN 235, NP 67, CA 60, ID 55 | | | | C31 |
| 7 | R1 S1: tetap kosong sesudah R1 | 54 baris | | | | C31 |
| 8 | Setiap baris koreksi benar-benar mengubah nilai | Untuk setiap baris, minimal satu kolom koreksi berbeda dari v0 | | | | C31 |
| 9 | `event_id` koreksi unik dan ada di tabel | Tidak ada `event_id` ganda dan semuanya ada di Delta v0 | | | | C31 |
| 10 | Varian terkumpul | Semua baris berada di `tahun = 2010`, jumlah baris sama dengan baris 3 sampai 5 | | | | C32 |
| 11 | Deterministik | Jalan kedua menghasilkan himpunan `event_id` yang sama | | | | C31 |
| 12 | `docs/hasil-revisi.md` | Memuat angka kriteria 1 sampai 5 dan cocok dengan tabel koreksi | | | | C33 |

Angka kriteria 1, 6, dan 7 dihitung ulang tanpa Spark oleh skrip Lampiran B. Rancangan Tabel 6 menyebut 1.562 baris untuk R1. Selisihnya dijelaskan di bagian 13.

Uji gagal: ubah sementara batas R1 dari 100 km menjadi 200 km. Kriteria 1 dan 7 harus GAGAL (pada 200 km yang terisi 1.547 baris, Lampiran B). Cara lain: hapus `orderBy("h", "event_id")`, kriteria 11 akan GAGAL karena urutan `limit` tanpa urutan tidak dijamin.

Kesalahan umum: `limit` tanpa `orderBy` sehingga pilihan berubah tiap jalan. R1 dihitung ulang di S2 sampai S4 dengan koordinat salinan yang sudah digeser, sehingga angka tidak lagi f kali S1. Memakai `round` Python. Tabel koreksi menyimpan semua kolom sehingga MERGE menimpa kolom yang tidak diubah.

Perkiraan: kerja 5 sampai 7 jam. Jalan R1 S1 kurang dari 2 menit (perkiraan), skenario lain beberapa menit.

### T4b. Revisi Delta lewat MERGE

| Butir | Isi |
|---|---|
| Pemilik | Storage Engineer B |
| Pengganti | Performance Analyst |
| Minggu | 2, mulai 24 November, tenggat 26 November 2026 |
| Prasyarat | T4a |

Berkas dan antarmuka: `delta/revisi.py --skenario s{n} --putaran r1|...|r5|semua [--varian tersebar|terkumpul] [--tabel utama|q5_terkumpul] [--catat] [--log jalur]`.

Langkah:

1. Tolak berjalan kalau versi terakhir tabel tidak sama dengan putaran dikurangi 1 (misalnya R3 hanya boleh dijalankan pada v2). Ini mencegah putaran dobel.
2. Untuk setiap putaran, baca tabel koreksi, kumpulkan daftar `tahun` yang terkena, lalu jalankan satu MERGE.
3. Kondisi MERGE memuat literal tahun supaya Delta bisa memangkas file:

```python
from delta.tables import DeltaTable

tahun = [r["tahun"] for r in koreksi.select("tahun").distinct().collect()]
kondisi = "t.event_id = k.event_id AND t.tahun IN ({})".format(", ".join(str(x) for x in sorted(tahun)))
kolom = [c for c in koreksi.columns if c not in ("event_id", "tahun")]
mulai = time.perf_counter()
(DeltaTable.forPath(spark, jalur).alias("t")
    .merge(koreksi.alias("k"), kondisi)
    .whenMatchedUpdate(set={c: "k." + c for c in kolom})
    .execute())
detik = time.perf_counter() - mulai
```

4. Ambil metrik dari baris terakhir `DESCRIBE HISTORY`: `numTargetRowsUpdated`, `numTargetFilesAdded`, `numTargetFilesRemoved`. Dengan `--catat`, tulis `results/q5.csv` (`storage=delta`) dan ukuran sesudah putaran ke `results/ukuran.csv` lewat `benchmark/ukuran.py` (kartu U1).
5. Varian terkumpul dijalankan pada `--tabel q5_terkumpul`: muat ulang v0 ke jalur sementara dengan `delta/muat_skenario.py --tujuan q5_terkumpul`, jalankan R1 dan R2, lalu R3 sampai R5 dengan `--varian terkumpul`, catat, lalu hapus jalur sementara.

Perintah:

```
docker compose exec -T spark python delta/revisi.py --skenario s1 --putaran semua --catat --log docs/bukti/uas/T4b_s1.log
docker compose exec -T spark python delta/revisi.py --skenario s4 --putaran semua --catat --log docs/bukti/uas/T4b_s4.log
docker compose exec -T spark python delta/revisi.py --skenario s4 --putaran semua --varian terkumpul --tabel q5_terkumpul --catat
```

Kriteria terima, untuk setiap skenario:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Riwayat | Versi 0 sampai 5, operasi `WRITE` lalu lima `MERGE` | C34 |
| 2 | Baris diperbarui | `numTargetRowsUpdated` setiap putaran sama dengan jumlah baris koreksi T4a | C34 |
| 3 | R1 | S1 v5: `country_code` null 54 baris. Kode terbanyak US 3.605, IN 1.500, PH 728, NP 548, CN 458, ID 410 | C35 |
| 4 | R2 | v5: `event_import_source = 'test'` 0 baris, `glc` bertambah 90 x f | C35 |
| 5 | R4 | Total korban v5 dikurangi v0 sama dengan jumlah `fatality_count` baru dikurangi lama pada baris koreksi R4 yang korbannya terisi di v0 | C35 |
| 6 | v0 tetap terbaca | `versionAsOf 0` memberi jumlah baris dan total korban yang sama dengan T3b | C35 |
| 7 | Tidak ada VACUUM | Riwayat tidak memuat operasi `VACUUM` | C34 |
| 8 | Q5 tercatat | `results/q5.csv` berisi 5 baris `delta tersebar` dan 3 baris `delta terkumpul` (R3 sampai R5) per skenario | C41 |

Uji gagal: jalankan `--putaran r3` dua kali. Jalan kedua harus ditolak dengan kode keluar 2 (langkah 1). Cara lain: ubah satu baris tabel koreksi R2 menjadi `event_id` yang tidak ada, kriteria 2 harus GAGAL.

Kesalahan umum: `whenMatchedUpdateAll` dengan tabel koreksi yang tidak berisi semua kolom (error skema, atau kolom lain menjadi null). Kondisi tanpa literal tahun sehingga varian terkumpul tetap membaca semua file dan H3 diuji tidak adil. Menjalankan `VACUUM` (dilarang README aturan 4).

Perkiraan: kerja 4 sampai 6 jam. Jalan S4 per putaran beberapa menit (perkiraan, diisi dari hasil).

### T4c. Revisi Parquet lewat tulis ulang partisi

| Butir | Isi |
|---|---|
| Pemilik | Performance Analyst |
| Pengganti | Storage Engineer B |
| Minggu | 2, mulai 24 November, tenggat 26 November 2026 |
| Prasyarat | T4a. Sebelum R3, jalankan `parquet/salin_versi.py` (kartu Q6) |

Berkas dan antarmuka: `parquet/revisi.py --skenario s{n} --putaran ... [--varian ...] [--tabel utama|q5_terkumpul] [--catat] [--log jalur]` dan berkas status `/glc/uas/s{n}/parquet/_putaran` berisi putaran terakhir (pengganti riwayat yang tidak dimiliki Parquet).

Langkah. Spark tidak boleh menimpa jalur yang sedang dibacanya, jadi penulisan lewat jalur antara lalu partisi ditukar:

1. Baca status `_putaran`. Tolak kalau tidak sama dengan putaran dikurangi 1.
2. Baca hanya partisi yang terkena: `spark.read.parquet(jalur).filter(F.col("tahun").isin(tahun))`.
3. `left join` dengan koreksi pada `event_id`, ganti kolom koreksi dengan `coalesce(k.kolom, t.kolom)`. Untuk R4 nilai baru 0 bukan null, jadi `coalesce` aman.
4. Tulis hasilnya ke `/glc/uas/s{n}/parquet_antara/r{i}` dengan `partitionBy("tahun")`. Pastikan penulisan selesai dan jumlah barisnya sama dengan jumlah baris partisi lama.
5. Untuk setiap tahun yang terkena: hapus `tahun=Y` di tabel, lalu `rename` folder `tahun=Y` dari jalur antara. Hapus jalur antara.
6. Tulis status `_putaran`. Hitung `file_dihapus` (jumlah file di partisi lama) dan `file_ditambah` (jumlah file di partisi baru). Dengan `--catat`, tulis `results/q5.csv` (`storage=parquet`).

```python
fs, _ = _sistem_berkas(spark, jalur_tabel)
Path = spark._jvm.org.apache.hadoop.fs.Path
for y in tahun:
    lama = Path(f"{jalur_tabel}/tahun={y}")
    baru = Path(f"{jalur_antara}/tahun={y}")
    fs.delete(lama, True)
    if not fs.rename(baru, lama):
        raise RuntimeError(f"rename gagal untuk tahun={y}")
```

Waktu `detik` diukur dari langkah 2 sampai langkah 5 selesai.

Perintah:

```
docker compose exec -T spark python parquet/revisi.py --skenario s1 --putaran semua --catat --log docs/bukti/uas/T4c_s1.log
docker compose exec -T spark python parquet/revisi.py --skenario s4 --putaran semua --catat --log docs/bukti/uas/T4c_s4.log
```

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Setara v5 | `exceptAll` dua arah antara Parquet sesudah R5 dan Delta v5 skenario yang sama, keduanya 0 baris | C36 |
| 2 | Jumlah baris | Tetap 11.033 x f | C36 |
| 3 | Partisi yang tidak terkena tidak disentuh | Waktu ubah file di partisi lain sama dengan sebelum putaran (varian terkumpul) | C37 |
| 4 | Jalur antara bersih | `/glc/uas/s{n}/parquet_antara` tidak ada lagi | C36 |
| 5 | Q5 tercatat | Sama dengan T4b kriteria 8, untuk `parquet` | C41 |

Uji gagal: matikan sementara langkah 4 bagian pemeriksaan jumlah baris, lalu buat koreksi yang menulis ke tahun yang salah. Kriteria 1 harus GAGAL. Cara lain: jalankan `--putaran r2` dua kali, jalan kedua harus ditolak.

Kesalahan umum: membaca dan menulis jalur yang sama dalam satu job (Spark menolak atau data hilang). Menghapus partisi lama sebelum jalur antara selesai ditulis (data hilang bila job gagal). Memakai `partitionOverwriteMode=dynamic` langsung ke tabel yang sedang dibaca.

Perkiraan: kerja 5 sampai 7 jam. Jalan S4 per putaran beberapa menit (perkiraan).

### T5. Agregasi analitik

Tambahan D33: kartu ini menghasilkan bukti pemrosesan bersama Q4 menurut bagian 3.P02 di bawah. Interpretasi ditulis di `docs/analisis-uas.md`. Untuk B1, jumlah kosong ditampilkan dari jumlah seluruh record kelompok dikurangi jumlah korban terisi pada kelompok dan filter yang sama. Nilai null tidak diganti nol. Skema CSV pada kartu ini tetap, tidak ada penambahan median atau kolom results melalui D33.

| Butir | Isi |
|---|---|
| Pemilik | Performance Analyst. B2 dan B4 ditulis Data Collection Engineer lewat pull request, B3 bersama Storage Engineer B |
| Pengganti | Storage Engineer B |
| Minggu | v0: 1, tenggat 22 November. v5: 2, tenggat 27 November 2026 |
| Prasyarat | T3b S1 untuk v0, T4b S1 untuk v5 |

Berkas dan antarmuka:

| Berkas | Antarmuka |
|---|---|
| `analitik/agregat.py` | `python analitik/agregat.py --versi v0\|v5\|semua [--log jalur]`. Membaca `/glc/uas/s1/delta` (`versionAsOf 0` untuk v0, versi 5 untuk v5), hanya baris asli. Menulis Delta `/glc/agregat/{kode}` (ganti hanya baris `versi` yang dihitung, lewat `replaceWhere`) dan CSV `results/analitik/{kode}.csv` berisi kedua versi |
| `analitik/cek_agregat.py` | `python analitik/cek_agregat.py [--log jalur]`. Menghitung ulang agregat v0 dari CSV mentah dengan modul `csv` Python (pola D13) dan membandingkan dengan `results/analitik/*.csv`. Agregat v5 dibandingkan dengan perhitungan yang sama atas Parquet S1 sesudah R5 |
| `analitik/grafik.py` | `python analitik/grafik.py`. Membaca hanya `results/analitik/*.csv`, menulis PNG ke `results/analitik/grafik/` |

Tabel agregat (kolom `versi` selalu ada):

| Kode | Kolom | Dipakai |
|---|---|---|
| `a1` | `versi, tahun, kategori, jumlah, korban` | A1, Q4, D1 |
| `a2` | `versi, bulan, kode, jumlah` | A2, D3 |
| `a3` | `versi, kode, negara, jumlah, korban` | A3, D2 |
| `a4` | `versi, lingkup, peringkat, event_id, judul, korban, kode` (`lingkup` bernilai `global` atau kode negara) | A4, D2 |
| `a5` | `versi, pemicu, ukuran, jumlah` | A5, D1 |
| `b1` | `versi, pemicu, kategori, terisi, total_korban, rata_korban, proporsi_berkorban` | B1, D3 |
| `b2` | `versi, tahun, jumlah, sumber` | B2, D4 |
| `b3` | `ukuran, nilai_v0, nilai_v5, selisih` | B3, D5 |
| `b4` | `versi, kode, jumlah, proporsi_exact, proporsi_25km_lebih` | B4, D3 |
| `kubus` | `versi, tahun, bulan, kode, kategori, pemicu, jumlah, korban, berkorban, terisi` | Kunci `kubus`, D1, D3, D5 |
| `akurasi` | `versi, kode, akurasi, jumlah` | Kunci `akurasi`, D3 |

Aturan nilai: `country_code` null ditulis `XX`, kategori, pemicu, ukuran, dan akurasi null ditulis `kosong`. "25 km atau lebih" berarti `location_accuracy` salah satu dari `25km`, `50km`, `100km`, `250km` (nilai yang ada di CSV, Lampiran B). Rata korban dan proporsi berkorban hanya dari baris dengan korban terisi.

Perintah:

```
docker compose exec -T spark python analitik/agregat.py --versi v0 --log docs/bukti/uas/T5_v0.log
docker compose exec -T spark python analitik/agregat.py --versi v5 --log docs/bukti/uas/T5_v5.log
docker compose exec -T spark python analitik/cek_agregat.py --log docs/bukti/uas/T5_cek.log
python analitik/grafik.py
```

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Agregat v0 sama dengan hitungan independen | `analitik/cek_agregat.py` LULUS untuk semua kode | C50 |
| 2 | Angka kunci v0 | Total kejadian 11.033, total korban 31.061, `kubus` 4.341 baris, `akurasi` 569 baris, `a1` 112 baris | C50 |
| 3 | Agregat v5 sama di dua storage | Hitungan atas Delta v5 sama dengan hitungan atas Parquet S1 sesudah R5 | C51 |
| 4 | B3 | `negara_kosong` 1.562 menjadi 54, `test` 90 menjadi 0 | C51 |
| 5 | Hanya baris asli | Mengganti sumber ke S4 memberi hasil yang sama dengan S1 untuk v0 | C52 |
| 6 | Grafik | Satu PNG untuk setiap kode A1 sampai B4 di `results/analitik/grafik/` | C53 |

Uji gagal: hapus sementara filter `is_synthetic = false` dan jalankan pada S2. Kriteria 2 dan 5 harus GAGAL (jumlah menjadi 10 kali).

Kesalahan umum: membaca versi terbaru untuk v0 setelah revisi berjalan (harus `versionAsOf 0`). Rata korban memasukkan baris null sebagai 0. `groupBy` membuang null tanpa diubah ke `XX` atau `kosong`.

Perkiraan: kerja 8 sampai 10 jam untuk semua kode. Jalan kurang dari 2 menit per versi (perkiraan).

### T6. Muat Redis UAS

| Butir | Isi |
|---|---|
| Pemilik | Storage Engineer A |
| Pengganti | Storage Engineer B |
| Minggu | 1: S4 v0 untuk ukur memori, tenggat 21 November. 2: S1 sampai S4 v5 dan S1 v0 dan v5 dengan agregat, tenggat 27 November 2026 |
| Prasyarat | T3b, dan T5 untuk `--agregat` |

Berkas dan antarmuka:

| Berkas | Antarmuka |
|---|---|
| `redis/muat_uas.py` | `python redis/muat_uas.py --skenario s{n} --versi 0\|5 [--agregat] [--jadikan-aktif] [--ulangan 3] [--catat] [--log jalur]`. Membaca Delta skenario pada versi itu, menulis kunci bagian 2.5 ke database 1. `--agregat` (hanya S1) menambah `kubus`, `sumber:tahun`, `akurasi` dari `/glc/agregat` dan `glc:selisih:v0:v5` dari tabel `b3` |
| `redis/kunci_uas.md` | Pemetaan kolom ke field, contoh perintah `redis-cli -n 1`, dan cara muat ulang |

Langkah:

1. Sambung ke Redis dengan `db=REDIS_DB_UAS`. Tolak berjalan kalau `db` bernilai 0.
2. `UNLINK` semua kunci `glc:v{versi}:*` di database 1 (pakai `SCAN`, jangan `KEYS`).
3. Baca Delta dengan `versionAsOf`, ambil kolom ringkas, dan tulis per partisi lewat `foreachPartition` atau `toLocalIterator` dengan pipeline 1.000 perintah per kirim.
4. Verifikasi: jumlah HASH `ev`, `ZCARD` `top:fatal`, jumlah kunci `country`, isi 20 HASH acak dibandingkan dengan Delta.
5. Tulis `glc:current` paling akhir, hanya dengan `--jadikan-aktif` dan hanya bila verifikasi lulus.
6. Dengan `--catat`, tulis `results/load.csv` (`storage=redis`, `versi_sumber=v0` atau `v5`) dan `used_memory` ke `results/ukuran.csv`.
7. Hentikan muat dan laporkan GAGAL kalau `used_memory` melewati 3,5 GB (batas container 4 GB, D24). Lihat bagian 10.

Urutan pemakaian Redis bergantian (tab UAS bagian E): untuk benchmark, muat S{n} v5 satu per satu sebelum Q1 sampai Q3 skenario itu. Setelah benchmark selesai, muat S1 v0 dan S1 v5 dengan `--agregat` untuk dashboard, lalu `--jadikan-aktif` pada v5.

Perintah:

```
docker compose exec -T spark python redis/muat_uas.py --skenario s4 --versi 0 --ulangan 3 --catat --log docs/bukti/uas/T6_s4_v0.log
docker compose exec -T spark python redis/muat_uas.py --skenario s1 --versi 0 --agregat --catat --log docs/bukti/uas/T6_s1_v0.log
docker compose exec -T spark python redis/muat_uas.py --skenario s1 --versi 5 --agregat --jadikan-aktif --catat --log docs/bukti/uas/T6_s1_v5.log
docker compose exec redis redis-cli -n 1 GET glc:current
```

Untuk L1, muat `--ulangan 3 --catat` dijalankan pada S1 sampai S4 untuk versi 0 (minggu 1) dan versi 5 (minggu 2, sebelum Q1 sampai Q3 skenario itu). Tiga ulangan muat S4 v5 yang dipakai H5 dimulai dari database 1 kosong (bagian 5).

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Jumlah HASH `ev` | 11.033 x f | C60 |
| 2 | `ZCARD glc:v0:top:fatal` | 9.648 x f. Untuk v5: jumlah baris dengan korban terisi di Delta v5 (bertambah karena R4 mengubah null menjadi 0) | C60 |
| 3 | Kunci `country` | 141 kunci (140 kode dan `XX`) pada v0 S1 | C60 |
| 4 | Q3 ID v0 S1 | `HGET glc:v0:country:ID jumlah` 355, `korban` 1697 | C61 |
| 5 | Kunci agregat v0 | `HLEN glc:v0:kubus` 4341, `HLEN glc:v0:akurasi` 569 | C61 |
| 6 | Isi HASH acak | 20 `event_id` acak sama dengan Delta pada field bagian 2.5 | C60 |
| 7 | `glc:current` | Bernilai 5 setelah muat S1 v5 dengan `--jadikan-aktif` | C60 |
| 8 | Database UTS tidak tersentuh | `redis-cli -n 0 DBSIZE` sebelum dan sesudah sama | C62 |
| 9 | Memori S4 tercatat | `results/ukuran.csv` berisi baris `redis` S4 dengan `byte_total` terisi | C42 |

Uji gagal: ubah satu field HASH lewat `redis-cli -n 1 HSET` lalu jalankan verifikasi (`--hanya-periksa`). Kriteria 6 harus GAGAL. Hentikan muat di tengah jalan (Ctrl+C), `glc:current` tidak boleh berubah.

Kesalahan umum: menulis ke database 0 sehingga kunci UTS terhapus. `KEYS glc:*` pada 1 juta kunci (memblokir Redis). Mengumpulkan semua baris dengan `collect()` di S4 sehingga driver kehabisan memori. Skor `recent` memakai waktu lokal.

Perkiraan: kerja 6 sampai 8 jam. Muat S1 sekitar 20 detik (muat Redis UTS 20 detik, log gate 1). S4 beberapa menit (perkiraan, diisi dari hasil dan menjadi data H5).

### T7. Kerangka dashboard

| Butir | Isi |
|---|---|
| Pemilik | Storage Engineer A |
| Pengganti | Storage Engineer B |
| Minggu | 1, tenggat 22 November 2026 |
| Prasyarat | T0, T6 (S1 v0 dengan agregat) |

Berkas dan antarmuka:

| Berkas | Antarmuka |
|---|---|
| `dashboard/app.py` | Titik masuk Streamlit dengan navigasi lima halaman dan pilihan versi di sidebar (bawaan nilai `glc:current`) |
| `dashboard/data.py` | Fungsi baca Redis: `koneksi()`, `versi_aktif()`, `kubus(versi) -> DataFrame`, `negara(versi, kode)`, `terbaru(versi, kode, n=20)`, `top(versi, kode=None, n=10)`, `kejadian(versi, event_id)`, `sumber(versi)`, `akurasi(versi)`, `selisih()`. Hanya baca, tidak ada perintah tulis |
| `dashboard/halaman/ringkasan.py`, `negara.py`, `pola.py`, `pelaporan.py`, `versi.py` | Satu berkas per halaman (kartu D1 sampai D5) |
| `tests/test_dashboard.py` | Uji dengan `streamlit.testing.v1.AppTest` dan Redis tiruan, atau Redis database 1 berisi S1 v0 |

Langkah: buat kerangka dengan lima halaman kosong, fungsi `data.py` lengkap, dan pemeriksaan bahwa `dashboard/` tidak memanggil perintah tulis Redis (`set`, `hset`, `zadd`, `delete`, `unlink`, `flushdb`).

Perintah:

```
docker compose --profile dashboard up -d --build dashboard
docker compose --profile dashboard exec -T dashboard python -m unittest tests.test_dashboard
```

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Lima halaman tampil tanpa pengecualian | AppTest menjalankan setiap halaman tanpa `exception` | C70 |
| 2 | Hanya baca | Tidak ada perintah tulis Redis di `dashboard/` | C71 |
| 3 | Database 1 | Koneksi memakai `REDIS_DB=1` | C71 |
| 4 | Pilihan versi | Daftar versi berasal dari kunci yang ada (`glc:v0:kubus`, `glc:v5:kubus`) | C70 |

Uji gagal: tambahkan sementara `r.set("x", 1)` di `data.py`, kriteria 2 harus GAGAL.

Kesalahan umum: dashboard dibiarkan menyala saat benchmark (dilarang tab UAS bagian F). Cache Streamlit tanpa batas waktu sehingga pergantian versi tidak terlihat.

Perkiraan: kerja 4 sampai 6 jam.

### D1 sampai D5. Halaman dashboard

Tambahan D33: seluruh halaman menampilkan versi, filter aktif, jumlah observasi sesuai cakupan, dan keterangan bahwa analitik memakai baris asli. Tampilan adalah hasil batch, bukan pemantauan kejadian langsung. Data kosong dibedakan dari angka nol. Label versi harus cocok dengan versi sumber data. Uji AppTest tambahan harus menolak fixture berlabel v5 yang masih membaca sumber v0. Batas inferensi R1 dan simulasi R3 sampai R5 harus terlihat pada halaman Versi data. Kriteria ini diperiksa melalui DOC04, di samping C72 sampai C76.

Semua halaman membaca kunci Redis S1 dari database 1. Angka yang diharapkan di bawah memakai v0 dan berasal dari Lampiran B, sehingga bisa diperiksa sebelum revisi selesai. Untuk v5, angka harus sama dengan `results/analitik/{kode}.csv` baris `versi=v5`.

| Kode | Halaman | Pemilik | Pengganti | Tenggat | Isi dan filter (tab UAS Tabel 7) |
|---|---|---|---|---|---|
| D1 | Ringkasan | Performance Analyst | Storage Engineer B | 22 November (kerangka v0), 28 November | Angka utama, tren per tahun (A1), komposisi pemicu dan ukuran (A5), cari satu kejadian (Q1). Filter tahun, kategori, pemicu, versi |
| D2 | Negara | Storage Engineer A | Storage Engineer B | 28 November | 15 negara teratas, ringkasan satu negara, 20 kejadian terakhir, kejadian paling mematikan (A3, A4, Q2, Q3). Filter negara, tahun |
| D3 | Pola dan keterkaitan | Performance Analyst | Storage Engineer B | 28 November | Musim per bulan (A2), korban per pemicu dan kategori (B1), akurasi lokasi (B4). Filter negara, kategori |
| D4 | Pelaporan | Performance Analyst | Storage Engineer B | 28 November | Jumlah kejadian dan jumlah sumber per tahun (B2). Filter rentang tahun |
| D5 | Versi data | Storage Engineer A | Storage Engineer B | 28 November | Perbandingan v0 dan v5 (B3). Pilihan ukuran pembanding negara, pemicu, korban |

Kriteria terima (diperiksa dengan AppTest, Cek C72 sampai C76):

| Kode | No | Pemeriksaan | Hasil yang diharapkan |
|---|---|---|---|
| D1 | 1 | Versi v0 tanpa filter | Total kejadian 11.033, total korban 31.061 |
| D1 | 2 | Filter tahun 2010 | Jumlah kejadian 1.536 |
| D1 | 3 | Cari `event_id` 4924 | Korban 5000 |
| D2 | 1 | Negara ID, v0 | Jumlah 355, korban 1.697 |
| D2 | 2 | 15 negara teratas v0 | Urutan pertama US (2.992), lalu IN (1.265). `XX` ditampilkan sebagai "Tanpa negara" dan tidak ikut peringkat |
| D2 | 3 | 10 kejadian paling mematikan global v0 | `event_id` 4924, 6009, 2218, 1078, 4652, 2989, 1538, 2990, 10790, 10029 |
| D3 | 1 | Bulan terbanyak, semua negara, v0 | Juli, 1.294 kejadian |
| D3 | 2 | B1, v0 | Dihitung dari 9.648 baris berkorban terisi, 2.442 di antaranya lebih dari 0 |
| D3 | 3 | B4, v0 | Jumlah baris per kode sama dengan `results/analitik/b4.csv` |
| D4 | 1 | Sumber per tahun | 2007: 230, 2010: 605, 2017: 700 |
| D4 | 2 | Rentang 2007 sampai 2017 | Jumlah kejadian 10.988 |
| D5 | 1 | Ukuran negara kosong | v0 1.562, v5 54 |
| D5 | 2 | Ukuran `test` | v0 90, v5 0 |
| D5 | 3 | Ukuran korban | Selisih sama dengan `b3.csv` baris `korban` |

Uji gagal untuk semua halaman: muat Redis S1 v0 dengan satu HASH `country:ID` diubah (`jumlah` 354). D2 kriteria 1 harus GAGAL. Untuk D1: muat agregat dari S2 tanpa filter baris asli, D1 kriteria 1 harus GAGAL.

Kesalahan umum: halaman menghitung ulang dari HASH `ev` satu per satu (lambat dan bisa berbeda dari agregat). Label negara memakai `country_name` dari baris acak padahal kode CZ punya dua nama (Czech Republic dan Czechia, Lampiran B).

Perkiraan: kerja 3 sampai 5 jam per halaman.

### A1 sampai A5, B1 sampai B4. Pertanyaan analitik

Tambahan kriteria terima D33, berlaku untuk setiap kode dan diperiksa melalui DOC03:

1. Entri pada `docs/analisis-uas.md` menyebut pertanyaan, metode, versi, filter, jumlah observasi, dan sumber hasil.
2. Grafik atau tabel diikuti interpretasi, keterbatasan, serta keputusan pengguna yang dibantu.
3. Analitik hanya memakai baris asli. S2 sampai S4 tidak dianggap penambahan kejadian nyata.
4. A1 dan B2 membahas kejadian tercatat dan cakupan pelaporan, tanpa klaim sebab-akibat. B1 menyebut penyebut data terisi dan jumlah kosong.
5. B3 memisahkan inferensi R1, penanganan penanda R2, dan revisi simulasi R3 sampai R5. Perbandingan versi bukan A/B testing pengguna.

Uji gagal narasi: interpretasi yang menyebut jumlah record S4 sebagai jumlah kejadian nyata harus ditolak meskipun angka tabelnya cocok. Penilaian makna dilakukan manusia, tidak cukup lewat pencarian kata. Median, distribusi tambahan, dan scatter plot ditunda sesuai UJ07, bukan bagian penerimaan kartu saat ini.

Semua dihitung oleh `analitik/agregat.py` (T5) dari baris asli S1. Kartu di bawah menetapkan pemilik isi, cara hitung, dan kriteria terima masing-masing. Pertanyaan dan keputusan yang didukung mengikuti tab UAS Tabel 5.

| Kode | Pemilik | Pengganti | Tenggat | Versi | Cara hitung |
|---|---|---|---|---|---|
| A1 | Performance Analyst | Storage Engineer B | 22 November (v0), 27 November (v5) | v0 dan v5 | `groupBy(tahun, kategori)`, `count`, `sum(fatality_count)` |
| A2 | Performance Analyst | Storage Engineer B | 27 November | v5 (v0 untuk uji) | `groupBy(bulan, kode)`, `count`. Peta panas untuk 15 kode teratas |
| A3 | Performance Analyst | Storage Engineer B | 27 November | v5 | `groupBy(kode, negara)`, `count`, `sum`. Nama negara diambil dari nilai terbanyak per kode |
| A4 | Performance Analyst | Storage Engineer B | 27 November | v5 | 10 teratas global dan per kode, urutan baku bagian 2.5 |
| A5 | Performance Analyst | Storage Engineer B | 27 November | v5 | `groupBy(pemicu, ukuran)`, `count` |
| B1 | Performance Analyst | Storage Engineer B | 27 November | v5 | Per pemicu dan kategori: jumlah baris korban terisi, total, rata-rata, proporsi lebih dari 0 |
| B2 | Data Collection Engineer | Storage Engineer A | 27 November | v5 | Per tahun 2007 sampai 2017: `count` dan `countDistinct(source_name)` |
| B3 | Storage Engineer B dan Performance Analyst | Performance Analyst | 27 November | v0 dibanding v5 | Baca `versionAsOf 0` dan versi 5, hitung ukuran pada tabel bagian 2.5 kunci `glc:selisih:v0:v5`, selisih per negara (`a3`) dan per pemicu (`a5`) |
| B4 | Data Collection Engineer | Storage Engineer A | 27 November | v5 | Per kode: jumlah, proporsi `exact`, proporsi 25 km atau lebih |

Kriteria terima (Cek C54 sampai C59):

| Kode | No | Pemeriksaan | Hasil yang diharapkan |
|---|---|---|---|
| A1 | 1 | Jumlah per tahun v0 (dijumlah dari semua kategori) | Sama dengan Lampiran B (21 tahun) |
| A1 | 2 | Total v0 | 11.033 kejadian, 31.061 korban |
| A1 | 3 | Total kejadian v5 | 11.033 (tidak ada putaran yang menambah atau menghapus baris) |
| A2 | 1 | Jumlah per bulan v0 dan v5 | Sama dengan Lampiran B. Tidak ada putaran yang mengubah tanggal, jadi v0 dan v5 sama |
| A3 | 1 | Lima kode teratas v5 | US 3.605, IN 1.500, PH 728, NP 548, CN 458 (setelah R1) |
| A3 | 2 | Kode teratas v0 | US 2.992, IN 1.265, PH 675, NP 481, CN 426 |
| A4 | 1 | 10 teratas global v0 | `event_id` 4924 (5000), 6009 (2100), 2218 (1765), 1078 (491), 4652 (430), 2989 (424), 1538 (388), 2990 (378), 10790 (329), 10029 (312) |
| A4 | 2 | 10 teratas v5 | Sama dengan Q2 Redis dan Spark pada S1 v5 |
| A5 | 1 | Jumlah per pemicu v0 | downpour 4.680, rain 2.592, unknown 1.691, continuous_rain 748, tropical_cyclone 561, kosong 23 |
| A5 | 2 | Pemicu v5 | Berubah hanya pada baris R5 (1.103 baris S1) |
| B1 | 1 | Dasar hitung v0 | 9.648 baris, 2.442 lebih dari 0, 7.206 bernilai 0 |
| B1 | 2 | Rata-rata | Sama dengan `cek_agregat.py` sampai 6 angka desimal |
| B2 | 1 | Sumber per tahun | 2007 230, 2008 300, 2009 235, 2010 605, 2011 540, 2012 316, 2013 462, 2014 524, 2015 636, 2016 668, 2017 700 |
| B2 | 2 | Kejadian 2007 sampai 2017 | 10.988 |
| B3 | 1 | Negara kosong | 1.562 menjadi 54 |
| B3 | 2 | `test` | 90 menjadi 0 |
| B3 | 3 | `exact` | v5 dikurangi v0 sama dengan baris R3 yang akurasinya bukan `exact` di v0 |
| B3 | 4 | Korban | v5 dikurangi v0 sama dengan T4b kriteria 5 |
| B3 | 5 | Baris berubah | Sama dengan banyak `event_id` di gabungan tabel koreksi R1 sampai R5 S1 |
| B4 | 1 | Jumlah kombinasi kode dan akurasi v0 | 569 |
| B4 | 2 | Proporsi | Antara 0 dan 1, dan jumlah baris per kode sama dengan `a3` |

Uji gagal: pada A1 dan B2, hitung sementara dari S2 tanpa filter baris asli, kriteria A1-2 dan B2-2 harus GAGAL. Pada B3, baca v5 sebagai `versionAsOf 4`, kriteria B3-5 harus GAGAL karena R5 belum masuk.

Kesalahan umum: menafsirkan kenaikan A1 sebagai kenaikan kejadian nyata tanpa B2 (risiko tafsir, tab UAS Tabel 16). Menyebut B3 sebagai besaran perbaikan nyata, padahal R3 sampai R5 simulasi.

Perkiraan: sudah termasuk T5. Penulisan tafsir di laporan 1 sampai 2 jam per pertanyaan.

### L1. Rekap waktu muat

| Butir | Isi |
|---|---|
| Pemilik | Performance Analyst |
| Pengganti | Storage Engineer B |
| Minggu | 1, tenggat 22 November. Redis v5 menyusul 27 November 2026 |
| Prasyarat | T3b, T3c, T6 |

L1 tidak punya skrip ukur sendiri. Angkanya ditulis `delta/muat_skenario.py`, `parquet/muat_skenario.py`, dan `redis/muat_uas.py` dengan `--catat`. Kartu ini memastikan kelengkapannya.

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Kelengkapan | `results/load.csv` berisi 3 ulangan untuk setiap pasangan skenario S1 sampai S4 dan storage `delta`, `parquet`, `redis` (Redis untuk `v0` dan `v5`). Total 48 baris | C40 |
| 2 | Konsistensi | `baris` sama dengan 11.033 x f, `baris_per_detik` sama dengan `baris / detik` (toleransi 0,1%) | C40 |
| 3 | M1 | Ada berkas `results/docker_stats/` untuk setiap sesi muat | C45 |

Uji gagal: hapus satu baris `results/load.csv` di salinan uji, kriteria 1 harus GAGAL.

Kesalahan umum: muat pertama sesudah container dinyalakan memuat waktu unduh jar. Catat ulangan pertama, tetapi beri `catatan` bila ada unduhan.

Perkiraan: 1 jam di luar waktu muat.

### Q1 sampai Q3. Lookup, top-N, dan ringkasan negara

| Butir | Isi |
|---|---|
| Pemilik | Storage Engineer A (Redis), Performance Analyst (Delta, Parquet, dan skrip) |
| Pengganti | Storage Engineer B |
| Minggu | 2, mulai 26 November, tenggat 28 November 2026 |
| Prasyarat | T4b, T4c, T6 (S{n} v5 dimuat sebelum skenario itu diuji) |

Berkas dan antarmuka: `benchmark/q1_q3.py --skenario s{n} --storage redis|delta|parquet --cache hangat|dingin [--catat] [--log jalur]`.

Definisi query (semua pada v5, Delta versi terbaru, Parquet sesudah R5, Redis `glc:v5`):

| Query | Parameter | Redis | Spark (Delta dan Parquet) |
|---|---|---|---|
| Q1 | `event_id` 4924 di S1, 4924 + (f dikurangi 1) x 1.000.000 di S2 sampai S4 (9004924, 49004924, 99004924) | `HGETALL glc:v5:ev:{id}` | `filter(event_id = id)` lalu `collect()` kolom ringkas |
| Q2g | 10 teratas global | `ZREVRANGE glc:v5:top:fatal 0 9 WITHSCORES` | `filter(fatality_count is not null).orderBy(desc(fatality_count), desc(cast(event_id as string))).limit(10)` |
| Q2n | 10 teratas `ID` | `ZREVRANGE glc:v5:top:fatal:ID 0 9 WITHSCORES` | Sama dengan Q2g ditambah `country_code = 'ID'` |
| Q3 | Negara `ID` | `HGETALL glc:v5:country:ID` dan `ZREVRANGE glc:v5:recent:ID 0 19` | `groupBy` jumlah, korban, per pemicu untuk `ID`, dan 20 terbaru urut `unix_timestamp(event_date)` turun lalu `event_id` teks turun |

Langkah:

1. Sebelum mengukur, jalankan keempat query sekali di ketiga storage dan bandingkan jawabannya. Kalau berbeda, berhenti dengan GAGAL dan tidak menulis `results/`.
2. Spark: catat `startup` (membuat `SparkSession` sampai aksi pertama), lalu per query 1 `pemanasan` dan 10 `hangat`. Waktu diukur dengan `time.perf_counter()` dan mencakup `collect()`.
3. Redis: 1 `pemanasan` dan 10 `hangat` per query lewat redis-py tanpa pipeline.
4. Cache dingin (hanya Delta dan Parquet): jalankan `--cache dingin` tiga kali, setiap kali setelah `docker compose restart spark`. Setiap jalan mencatat satu eksekusi per query.
5. Dashboard harus mati dan pencatat M1 harus berjalan.

Perintah (contoh S4, ulangi untuk S1 sampai S3 setelah Redis diisi skenario itu):

```
docker compose exec -T spark python redis/muat_uas.py --skenario s4 --versi 5
python benchmark/docker_stats.py --sesi Q13_s4 --mulai
docker compose exec -T spark python benchmark/q1_q3.py --skenario s4 --storage redis --cache hangat --catat
docker compose exec -T spark python benchmark/q1_q3.py --skenario s4 --storage delta --cache hangat --catat
docker compose exec -T spark python benchmark/q1_q3.py --skenario s4 --storage parquet --cache hangat --catat
docker compose restart spark
docker compose exec -T spark python benchmark/q1_q3.py --skenario s4 --storage delta --cache dingin --catat
python benchmark/docker_stats.py --sesi Q13_s4 --berhenti
```

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Jawaban sama di tiga storage | Langkah 1 LULUS untuk S1 sampai S4, dicatat di log | C43 |
| 2 | Jawaban Q1 S1 | `korban` 5001 untuk 4924 (naik +1 oleh R4 deterministik pada S1 v5, konsisten dengan A4 v5, sementara S2 sampai S4 tetap 5000) | C43 |
| 3 | Jawaban Q2g S1 | Sama dengan A4 v5 | C43 |
| 4 | Kelengkapan `hangat` | 10 baris per skenario, storage, dan query: 4 x 3 x 4 x 10 = 480 baris | C44 |
| 5 | Kelengkapan `dingin` | 3 baris per skenario, storage Spark, dan query: 4 x 2 x 4 x 3 = 96 baris | C44 |
| 6 | `startup` | Minimal satu baris per skenario dan storage Spark | C44 |
| 7 | Nilai masuk akal | Semua `ms` lebih dari 0 | C44 |
| 8 | M1 | Ada `results/docker_stats/Q13_s{n}*.csv` tanpa container `dashboard` | C45 |

Uji gagal: muat Redis S4 v0 (bukan v5) lalu jalankan `q1_q3.py --storage redis`. Langkah 1 harus GAGAL karena Q2 berbeda dengan Delta v5 (R4 mengubah korban).

Kesalahan umum: Q2 Spark diurutkan dengan `event_id` naik sehingga berbeda dengan Redis pada skor seri. Mengukur Spark tanpa `collect()` (lazy, tidak ada kerja). Membandingkan Redis S4 dengan Delta S3.

Perkiraan: kerja 6 sampai 8 jam. Jalan sekitar 30 sampai 60 menit untuk semua skenario termasuk restart (perkiraan).

### Q4. Agregasi tahun dan kategori

Tambahan D33: bukti P02 wajib tersedia untuk sedikitnya satu agregasi representatif pada T5 atau Q4. Bukti itu terpisah dari 208 baris pengukuran Q4. Pemanggilan `explain`, pengambilan gambar, dan penulisan metadata tidak masuk interval pengukuran. Jika event log aktif selama uji, statusnya sama pada percobaan yang dibandingkan dan dicatat.

| Butir | Isi |
|---|---|
| Pemilik | Performance Analyst |
| Pengganti | Storage Engineer B |
| Minggu | v0: 1, tenggat 22 November, sebelum revisi. v5: 2, tenggat 28 November 2026 |
| Prasyarat | T3b dan T3c untuk v0, T4b dan T4c untuk v5 |

Berkas dan antarmuka: `benchmark/q4.py --skenario s{n} --storage delta|parquet --versi v0|v5 --cache hangat|dingin [--catat]`. Query: `groupBy(tahun, landslide_category).agg(count, sum(fatality_count))` pada semua baris skenario lalu `collect()`.

Q4 v0 diukur pada minggu 1 saat Delta dan Parquet masih berisi v0, supaya keduanya dibaca tanpa time travel. Q4 v5 diukur setelah revisi pada versi terbaru.

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Jumlah kelompok v0 | 112 per skenario | C46 |
| 2 | Isi v0 | Setiap `count` dan `sum` di S{n} sama dengan f kali nilai S1 | C46 |
| 3 | Delta sama dengan Parquet | Hasil v0 dan v5 identik di kedua storage | C46 |
| 4 | Kelengkapan | 10 `hangat` dan 3 `dingin` per skenario, storage, dan versi: 4 x 2 x 2 x 13 = 208 baris | C46 |

Uji gagal: jalankan `--versi v0` pada Delta setelah revisi tanpa `versionAsOf 0`. Kriteria 2 harus GAGAL.

Kesalahan umum: Q4 v0 diukur setelah revisi dengan time travel di Delta tetapi tanpa time travel di Parquet (tidak setara).

Perkiraan: kerja 2 sampai 3 jam. Jalan sekitar 20 menit untuk semua skenario (perkiraan).

### Q5. Biaya koreksi

| Butir | Isi |
|---|---|
| Pemilik | Storage Engineer B (Delta), Performance Analyst (Parquet) |
| Pengganti | Saling menggantikan |
| Minggu | 2, tenggat 27 November 2026 |
| Prasyarat | T4a |

Angkanya ditulis `delta/revisi.py` dan `parquet/revisi.py` dengan `--catat` (T4b, T4c). Tab UAS Tabel 8 meminta S2 sampai S4 dengan S1 sebagai pembanding, jadi keempat skenario dijalankan.

Varian (usulan U7):

| Varian | Putaran | Tabel |
|---|---|---|
| `tersebar` | R1 sampai R5 dengan pilihan acak dari seluruh tabel | Tabel utama, menghasilkan v5 yang dipakai analitik, Q1 sampai Q4, dan Q6 |
| `terkumpul` | R3 sampai R5 dengan pilihan hanya dari `tahun = 2010`, didahului R1 dan R2 biasa | Tabel sementara `q5_terkumpul`, dihapus setelah dicatat |

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Kelengkapan | Per skenario dan storage: 5 baris `tersebar`, 3 baris `terkumpul`. Total 4 x 2 x 8 = 64 baris | C41 |
| 2 | Baris | `baris_koreksi` sama dengan T4a, `baris_diperbarui` sama dengan `baris_koreksi` untuk Delta | C41 |
| 3 | File | `file_ditambah` dan `file_dihapus` terisi dan lebih dari 0 | C41 |
| 4 | Terkumpul hanya satu partisi | Untuk Parquet varian terkumpul, `file_dihapus` sama dengan jumlah file di `tahun=2010` | C41 |
| 5 | Tabel sementara terhapus | `/glc/uas/s{n}/q5_terkumpul` tidak ada | C41 |

Uji gagal: jalankan varian terkumpul dengan tabel koreksi tersebar. Kriteria 4 harus GAGAL.

Kesalahan umum: varian terkumpul dijalankan di tabel utama sehingga v5 tidak lagi sama dengan rencana. Lupa menghapus tabel sementara sehingga U1 terganggu.

Perkiraan: termasuk T4b dan T4c. Varian terkumpul menambah sekitar setengah waktu jalan revisi (perkiraan).

### Q6. Time travel dan selisih

| Butir | Isi |
|---|---|
| Pemilik | Storage Engineer B (Delta), Performance Analyst (Parquet) |
| Pengganti | Saling menggantikan |
| Minggu | 2, mulai 26 November, tenggat 27 November 2026 |
| Prasyarat | T4b, T4c. Salinan Parquet dibuat sebelum R3 |

Berkas dan antarmuka:

| Berkas | Antarmuka |
|---|---|
| `parquet/salin_versi.py` | `python parquet/salin_versi.py --skenario s{n} [--catat]`. Dijalankan setelah R2 dan sebelum R3. Menyalin `/glc/uas/s{n}/parquet` ke `parquet_salinan_v2` dengan `FileUtil.copy` Hadoop. Mencatat `persiapan_detik` dan `persiapan_byte` |
| `delta/time_travel.py` | `python delta/time_travel.py --skenario s{n} --cache hangat\|dingin [--catat]`. Membaca `versionAsOf 2` dan versi terbaru, menghitung selisih |
| `parquet/time_travel.py` | Sama, membaca `parquet_salinan_v2` dan tabel terkini |

Perhitungan selisih (sama di kedua storage):

```python
lama = baca_versi_lama()
baru = baca_versi_terbaru()
selisih_korban = (baru.agg(F.sum("fatality_count")).first()[0]
                  - lama.agg(F.sum("fatality_count")).first()[0])
kolom = [c for c in KOLOM_BERSIH if c != "event_id"]
sidik = lambda df: df.select("event_id", F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit("\u0000")) for c in kolom]).alias("s"))
baris_berubah = (sidik(lama).alias("a").join(sidik(baru).alias("b"), "event_id")
                 .filter(F.col("a.s") != F.col("b.s")).count())
```

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Delta sama dengan Parquet | `selisih_korban` dan `baris_berubah` sama di kedua storage per skenario | C47 |
| 2 | Nilai benar | `baris_berubah` sama dengan banyak `event_id` gabungan koreksi R3, R4, R5. `selisih_korban` sama dengan T4b kriteria 5 | C47 |
| 3 | Kelengkapan | S2 sampai S4 (dan S1 untuk B3) dengan 10 `hangat` dan 3 `dingin` per storage | C47 |
| 4 | Persiapan Parquet | `persiapan_byte` terisi untuk setiap skenario | C47 |

Uji gagal: buat salinan Parquet setelah R3 (bukan sebelum). Kriteria 1 harus GAGAL karena salinan tidak lagi setara v2.

Kesalahan umum: membandingkan dengan `versionAsOf 0` sehingga R1 dan R2 ikut terhitung (tab UAS Tabel 8 meminta versi sebelum koreksi simulasi). Lupa membuat salinan sebelum R3 (harus mengulang R1 sampai R5 dari v0).

Perkiraan: kerja 4 sampai 5 jam. Jalan beberapa menit per skenario (perkiraan).

### U1. Ukuran disk dan memori Redis

| Butir | Isi |
|---|---|
| Pemilik | Performance Analyst |
| Pengganti | Storage Engineer B |
| Minggu | 1 (v0) dan 2 (r1 sampai r5, Redis v5) |
| Prasyarat | T3b, T3c, T6 |

Berkas dan antarmuka: `benchmark/ukuran.py --skenario s{n} --storage delta|parquet|redis --tahap v0|r1|...|r5 [--catat]`. Untuk Delta dan Parquet memakai `FileSystem.getContentSummary` Hadoop dari container `spark`: `byte_data` (semua file kecuali `_delta_log`), `byte_log` (`_delta_log`), `jumlah_file`. Untuk Redis: `INFO memory` (`used_memory`) dan `DBSIZE` database 1.

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Kelengkapan | Delta dan Parquet: 6 tahap per skenario. Redis: v0 S4 dan v5 S1 sampai S4 | C42 |
| 2 | Delta tidak mengecil | `byte_total` Delta tidak turun dari v0 ke r5 (file lama tetap ada karena tidak ada VACUUM) | C42 |
| 3 | Rasio | `rasio_csv` sama dengan `byte_total / byte_csv_sumber` | C42 |
| 4 | Replikasi | `byte_total` sesuai replikasi 1 (D25), dibuktikan `hdfs fsck` di T3b | C22 |

Uji gagal: catat ukuran Delta setelah `VACUUM` pada tabel uji kecil (bukan tabel eksperimen). Kriteria 2 harus GAGAL.

Kesalahan umum: memakai `hdfs dfs -du` tanpa `-s` lalu salah menjumlah. Menghitung ukuran dengan replikasi (kolom kedua `du`).

Perkiraan: kerja 2 sampai 3 jam.

### M1. Pemakaian CPU dan RAM

| Butir | Isi |
|---|---|
| Pemilik | Storage Engineer A |
| Pengganti | Storage Engineer B |
| Minggu | 1, siap sebelum muat S4 (20 November 2026) |
| Prasyarat | T0 |

Berkas dan antarmuka: `benchmark/docker_stats.py --sesi <nama> --mulai|--berhenti [--selang 2]`, dijalankan di komputer. `--mulai` menjalankan proses latar yang memanggil `docker stats --no-stream --format "{{json .}}"` setiap 2 detik dan menulis `results/docker_stats/{sesi}_{waktu}.csv`. `--berhenti` menghentikannya lewat berkas PID di `logs/`.

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Setiap sesi uji inti punya berkas | Sesi L1, Q13, Q4, Q5, Q6 per skenario | C45 |
| 2 | Kerapatan sampel | Selang antar sampel container yang sama paling lama 5 detik | C45 |
| 3 | Isi | Empat container `glc-uts-*`, `mem_batas_byte` sama untuk semua (D24) | C45 |
| 4 | Dashboard mati | Tidak ada container `dashboard` pada sesi benchmark | C45 |

Uji gagal: jalankan sesi dengan dashboard menyala. Kriteria 4 harus GAGAL.

Kesalahan umum: `docker stats` tanpa `--no-stream` sehingga proses tidak pernah kembali. Satuan memori tidak diubah ke byte (keluaran `docker stats` berbentuk teks seperti `1.2GiB`).

Perkiraan: kerja 2 sampai 3 jam.

### G1. Gagal tulis (cadangan 1)

| Butir | Isi |
|---|---|
| Pemilik | Storage Engineer B |
| Pengganti | Performance Analyst |
| Minggu | 3, mulai 30 November, tenggat 2 Desember 2026. Hanya setelah semua uji inti punya berkas hasil |
| Prasyarat | Semua kartu uji inti Diterima |

Berkas dan antarmuka: `delta/gagal_tulis.py --storage delta|parquet --tahap siapkan|tulis|periksa`. `siapkan` membuat tabel sementara di `/glc/uas/s2/g1/` berisi S2 v0 (110.330 baris). `tulis` menambahkan S2 sekali lagi (append) ke tabel itu. `periksa` membaca tabel dan mencetak jumlah baris dan riwayat.

Langkah (Rancangan bagian 7, uji gagal tulis):

1. `siapkan` untuk Delta dan Parquet.
2. Jalankan `tulis` di latar: `docker compose exec -d spark python delta/gagal_tulis.py --storage delta --tahap tulis`.
3. Pantau HDFS sampai berkas `part-` baru muncul di tabel, lalu hentikan paksa: `docker compose exec spark pkill -9 -f gagal_tulis.py`.
4. `periksa`. Catat jumlah baris sebelum, sesudah, dan riwayat Delta.
5. Ulangi untuk Parquet. Tulis `results/gagal_tulis.md` lalu hapus `/glc/uas/s2/g1`.

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Bukti penghentian | Log memuat waktu kill dan daftar berkas `part-` yang sudah tertulis sebelum kill | C80 |
| 2 | Tabel jumlah baris | `results/gagal_tulis.md` memuat jumlah sebelum dan sesudah untuk kedua storage, apa adanya, termasuk bila hasil tidak sesuai dugaan Rancangan | C80 |
| 3 | Riwayat Delta | Versi terakhir sebelum dan sesudah kill dicatat | C80 |
| 4 | Bersih | `/glc/uas/s2/g1` sudah dihapus | C80 |

Uji gagal: kill dilakukan setelah job selesai. Kriteria 1 harus GAGAL karena tidak ada berkas `part-` baru yang tertulis sebelum kill dan job sudah tercatat selesai.

Kesalahan umum: kill terlalu cepat sehingga belum ada berkas yang tertulis (uji tidak bermakna). Menjalankan G1 pada tabel utama.

Perkiraan: kerja 3 sampai 4 jam.

### P1. Pemulihan Redis (cadangan 2)

| Butir | Isi |
|---|---|
| Pemilik | Storage Engineer A |
| Pengganti | Storage Engineer B |
| Minggu | 3, mulai 3 Desember, tenggat 4 Desember 2026 |
| Prasyarat | G1 selesai |

Berkas dan antarmuka: `redis/pemulihan.py --skenario s{n} --jenis kill|bangun-ulang [--catat]`, dijalankan di komputer. Hanya memakai pustaka standar dan `docker compose exec redis redis-cli -n 1`.

Langkah:

1. `kill`: pastikan S{n} v5 dimuat, catat `DBSIZE`, jalankan `docker kill --signal SIGKILL glc-uts-redis-1` sekitar 2 detik setelah penulisan terakhir, nyalakan `docker compose up -d redis`, tunggu sehat, catat `DBSIZE`.
2. `bangun-ulang`: `redis-cli -n 1 FLUSHDB` (hanya database 1, jangan `FLUSHALL`), jalankan `redis/muat_uas.py --skenario s{n} --versi 5 --jadikan-aktif`, catat waktu dan `used_memory`.
3. Tulis satu baris `results/pemulihan.csv` per percobaan.

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Kelengkapan | `kill` dan `bangun-ulang` untuk S1 sampai S4 | C81 |
| 2 | Database UTS aman | `DBSIZE` database 0 sama sebelum dan sesudah | C81 |
| 3 | Konsistensi | `bangun-ulang`: `kunci_sesudah` sama dengan jumlah kunci hasil `muat_uas.py` | C81 |

Uji gagal: jalankan `bangun-ulang` dengan `FLUSHALL` pada salinan uji, kriteria 2 harus GAGAL.

Kesalahan umum: `FLUSHALL` menghapus database 0 (kunci UTS). Membaca `DBSIZE` sebelum Redis selesai memuat AOF (`loading:1` di `INFO persistence`).

Perkiraan: kerja 3 sampai 4 jam.

### K1. Konkurensi (cadangan 3)

| Butir | Isi |
|---|---|
| Pemilik | Performance Analyst |
| Pengganti | Storage Engineer B |
| Minggu | 3, mulai 5 Desember, tenggat 6 Desember 2026 |
| Prasyarat | P1 selesai |

Berkas dan antarmuka: `benchmark/konkurensi.py --skenario s4 --storage redis|delta|parquet --klien 1 10 50 --durasi 60 [--catat]`. Redis: N thread dengan satu `ConnectionPool`. Delta dan Parquet: N thread dalam satu `SparkSession` dengan `spark.scheduler.mode=FAIR`. Setiap thread menjalankan Q1, Q2g, Q2n, Q3 bergiliran selama durasi.

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Kelengkapan | 3 storage x 4 query x 3 jumlah klien = 36 baris di `results/konkurensi.csv` | C82 |
| 2 | Konsistensi | `qps` sama dengan `jumlah_query / durasi_detik` | C82 |
| 3 | Jawaban benar | Setiap jawaban sama dengan jawaban Q1 sampai Q3 tunggal (diperiksa pada 1% eksekusi acak) | C82 |

Uji gagal: jalankan dengan durasi 0, kriteria 2 harus GAGAL (pembagian nol ditolak).

Kesalahan umum: 50 thread Spark pada 2 CPU (D24) membuat antrean panjang. Itu hasil yang sah dan dicatat, bukan alasan menaikkan batas hanya untuk Spark.

Perkiraan: kerja 4 sampai 5 jam.

### H. Ringkasan hasil dan penilaian H1 sampai H5

| Butir | Isi |
|---|---|
| Pemilik | Performance Analyst |
| Pengganti | Storage Engineer B |
| Minggu | Penilaian kandidat paket 28 November, diperiksa 29 November untuk pengumpulan 30 November (D33). Revisi setelah itu diberi versi terpisah |
| Prasyarat | Semua uji inti |

Berkas dan antarmuka: `benchmark/ringkas.py` membaca semua CSV mentah dan menulis `results/ringkasan.csv`. `benchmark/nilai_hipotesis.py` membaca `ringkasan.csv`, `q5.csv`, `q6.csv`, `ukuran.csv`, `load.csv` dan menulis `results/hipotesis.md` dengan status Didukung, Tidak didukung, atau Belum bisa dinilai beserta angkanya. Aturan penilaian ada di bagian 5.

Jika pada pembekuan paket masih ada masukan yang belum tersedia, hipotesis terkait ditulis Belum bisa dinilai. Kondisi itu tidak memenuhi prasyarat penyelesaian kartu H. Jangan mengisi hasil hilang dengan nol atau mengubah ambang hipotesis agar paket terlihat lengkap.

Kriteria terima:

| No | Pemeriksaan | Hasil yang diharapkan | Cek |
|---|---|---|---|
| 1 | Persentil | `p50_ms` dan `p95_ms` di `ringkasan.csv` sama dengan hitungan ulang dari berkas mentah memakai metode bagian 2.4 | C90 |
| 2 | Status hipotesis | Setiap H punya status dan angka yang bisa ditelusuri ke baris `results/` | C91 |
| 3 | Tidak ada angka tangan | `ringkasan.csv` dan `hipotesis.md` dihasilkan ulang tanpa perbedaan | C91 |

Uji gagal: ubah satu nilai `ms` di salinan `q1_q3.csv`. Kriteria 1 harus GAGAL bila `ringkasan.csv` tidak dibuat ulang.

Perkiraan: kerja 5 sampai 6 jam.

### V. Pemeriksa otomatis

| Butir | Isi |
|---|---|
| Pemilik | Performance Analyst |
| Pengganti | Project Lead |
| Minggu | 2, tenggat 27 November 2026. Pemeriksaan C01 sampai C24 sudah dipakai sejak minggu 1 lewat perintah manual di kartu |
| Prasyarat | T0 |

Spesifikasinya di bagian 8. Kriteria terima: setiap nomor cek di bagian 8 punya fungsi dan uji unit di `tests/test_periksa_uas.py`, dan setiap uji gagal pada kartu membuat pemeriksa yang sesuai mengembalikan GAGAL.

D33 menambahkan DOC01 sampai DOC06 menurut bagian 8.1, tanpa mengganti arti C01 sampai C99. Pemeriksa harus membedakan status paket dokumentasi dan status implementasi. Tinjauan manusia yang belum dilakukan tidak boleh dinyatakan lulus otomatis.

Uji gagal: ganti sementara isi `results/q1_q3.csv` di salinan uji dengan 479 baris hangat. `python benchmark/periksa_uas.py --cek C44` harus GAGAL dan berkode keluar 1. Cara lain: jalankan pemeriksa pada folder `results/` kosong, semua cek berkas inti harus GAGAL, bukan LULUS karena tidak ada yang diperiksa.

Perkiraan: kerja 8 sampai 10 jam.

### 3.P02. Bukti eksekusi Spark tambahan D33

Pemilik: Storage Engineer B dan Performance Analyst. Prasyarat: T3b atau T3c. Pelaksanaan bersama T5 atau Q4, tanpa perubahan topologi.

Keluaran baru: `docs/bukti/uas/pemrosesan_spark.log` dan bukti stage serta task pada `docs/bukti/uas/pemrosesan/`. Berkas baru dibuat saat eksperimen benar-benar dijalankan, bukan diisi dengan hasil perkiraan.

1. Catat komit dan hash kode, skenario, versi, filter, master Spark, `defaultParallelism`, jumlah partisi input, konfigurasi shuffle, dan adaptive execution efektif.
2. Simpan `df.explain(mode="formatted")` di luar interval pengukuran. Jalankan action dan simpan hasil yang cocok dengan pemeriksa independen.
3. Ambil bukti task dan stage dari Spark UI atau event log. Bedakan rencana, task yang selesai, dan task yang benar-benar berjalan bersamaan. Jangan menyamakan partisi tahun dengan task paralel.
4. Jelaskan scan, filter atau proyeksi, agregasi parsial, shuffle bila ada, serta penggabungan akhir menurut eksekusi aktual.
5. Jika bukti tidak menunjukkan pekerjaan paralel, telusuri konfigurasi dan ukuran input, lalu laporkan keterbatasan. Tidak ada klaim paralelisme hanya dari `local[*]`.

Kriteria terima DOC02: seluruh metadata tersedia, action selesai, hasil cocok, dan bukti pembagian serta penggabungan pekerjaan dapat dibaca. Uji gagal: `explain` saja tanpa bukti eksekusi harus gagal memenuhi DOC02. Pemeriksaan ini tidak membuktikan komputasi antarmesin.

## 4. Aturan pengukuran benchmark

Aturan tab UAS bagian F dan Rancangan bagian 7, dirinci supaya sama di semua skrip:

| Butir | Aturan |
|---|---|
| Pemanasan dan ulangan | 1 pemanasan lalu 10 ulangan per query. Pemanasan dicatat dengan `cache=pemanasan` dan tidak ikut persentil |
| Persentil | p50 dan p95 dalam milidetik, metode peringkat terdekat (bagian 2.4) |
| Cache hangat | Proses dan `SparkSession` yang sama, setelah pemanasan |
| Cache dingin | Delta dan Parquet saja: satu eksekusi per query pada proses baru setelah `docker compose restart spark`, diulang 3 kali. Cache halaman VM Docker tidak dikosongkan. Keterbatasan ini ditulis di laporan |
| Startup Spark | Dari awal skrip sampai aksi pertama selesai, dicatat terpisah (`cache=startup`) |
| Pengukur waktu | `time.perf_counter()`. Spark diukur sampai `collect()` atau `count()` selesai |
| Muat (L1) | 3 ulangan per skenario dan storage, setiap ulangan dari tabel kosong |
| Batas sumber daya | 4 GB RAM dan 2 CPU per layanan (D24). Kalau S4 butuh lebih, nilai dinaikkan untuk semua layanan sekaligus lewat `BATAS_RAM` dan `BATAS_CPU`, dicatat sebagai keputusan, dan skenario yang sudah diukur dengan batas lama diulang |
| Redis bergantian | Untuk Q1 sampai Q3 skenario S{n}, database 1 hanya berisi kunci S{n} v5. Sebelum pindah skenario, jalankan `muat_uas.py` skenario berikutnya (kunci versi yang sama dihapus dan ditulis ulang). Setelah semua benchmark, muat S1 v0 dan v5 dengan agregat untuk dashboard |
| Lingkungan bersih | Dashboard mati (`docker compose --profile dashboard stop dashboard`). Tidak ada aplikasi berat lain di komputer. Laptop tersambung ke listrik. M1 berjalan untuk setiap sesi |
| Percobaan menyimpang | Bila p95 lebih dari 3 kali p50 atau satu ulangan lebih dari 3 kali median (usulan), ulangi satu kali seluruh sesi. Kedua hasil disimpan di `results/` dengan `catatan` atau baris terpisah, dan keduanya dilaporkan. Tidak ada hasil yang dibuang |
| Urutan sesi | Per skenario: Redis, Delta, Parquet. Urutan dicatat di log supaya efek urutan bisa diperiksa |
| Mesin | Semua uji resmi di komputer Project Lead yang tercatat di `docs/mesin.md` (U15). Anggota boleh mengembangkan dan mencoba di komputernya sendiri, tetapi angka yang masuk `results/` di `main` dijalankan ulang di komputer Project Lead |

## 5. Penilaian H1 sampai H5

Kriteria dari tab UAS Tabel 9. Ambang untuk kata yang belum terukur adalah usulan U8 dan harus disahkan sebelum uji dimulai, supaya kesimpulan tidak disesuaikan dengan hasil. `benchmark/nilai_hipotesis.py` menerapkan aturan ini apa adanya.

| Kode | Data | Dinyatakan didukung bila | Ambang usulan |
|---|---|---|---|
| H1 | `ringkasan.csv` (Q1, Q2g, Q2n, Q3, `cache=hangat`) | Untuk setiap skenario dan query, p50 Redis lebih rendah dari p50 Delta dan p50 Parquet, dan rasio p50 Spark terhadap p50 Redis di S4 lebih besar dari di S1 untuk setiap query dan kedua storage Spark | Tidak ada ambang tambahan. "Jauh lebih cepat" dilaporkan sebagai besar rasio. Perilaku banyak klien hanya dinilai kalau K1 dikerjakan |
| H2 | `ringkasan.csv` (Q4 v0 dan v5, `hangat`) | `abs(p50 Delta - p50 Parquet) / p50 Parquet` kurang dari 0,10 pada setiap skenario dan versi | Dari tab |
| H3 | `q5.csv` (R3 sampai R5), `ukuran.csv` (tahap r5) | Rasio `file_ditambah` Delta terhadap Parquet antara 0,8 dan 1,25 pada varian tersebar, paling besar 0,5 pada varian terkumpul, pada S2 sampai S4. Dan `byte_total` Delta lebih besar dari Parquet pada tahap r5 | 0,8 sampai 1,25 untuk "mendekati 1", paling besar 0,5 untuk "jauh di bawah 1" |
| H4 | `q6.csv`, `ukuran.csv` | Delta menjalankan Q6 tanpa persiapan (`persiapan_byte` kosong), dan `persiapan_byte` Parquet dibagi `byte_total` Parquet tahap r2 antara 0,8 dan 1,2 | 0,8 sampai 1,2 untuk "mendekati satu versi data" |
| H5 | `load.csv` (Redis, S4, `v5`), `ukuran.csv` (Redis S4 v5) | Median `detik` muat Redis S4 v5 dari database 1 kosong paling lama 600 detik, dan `used_memory` kurang dari 1.000.000.000 byte | 600 detik untuk "hitungan menit". 1 GB dibaca sebagai 10^9 byte |

Untuk H5, sebelum tiga ulangan muat S4 v5 yang dipakai penilaian, database 1 dikosongkan dengan `redis-cli -n 1 FLUSHDB`. Kehilangan data saat container mati hanya dinilai kalau P1 dikerjakan.

Hipotesis yang tidak didukung tetap ditulis lengkap dengan angkanya. Hipotesis yang datanya tidak lengkap ditulis "Belum bisa dinilai" beserta data yang kurang.

## 6. Jadwal per minggu

D33 menetapkan paket dokumentasi untuk 30 November 2026. Tanggal presentasi tetap mengikuti koordinasi PJ, dengan rentang persiapan 30 November sampai 4 Desember dari transkrip 19 November. Kalender awal di bawah dipertahankan sebagai riwayat. Jadwal pemulihan berikut yang berlaku untuk pekerjaan tersisa pada 20 November.

| Tanggal | Pekerjaan dan titik pemeriksaan |
|---|---|
| 20 sampai 22 November | T0 sampai T2 sudah selesai menurut bukti tersimpan. Lanjut T3a, T3b dan T3c S1 lalu S4 lalu S2 dan S3. M1 siap sebelum muat S4. T6 S4 v0, U1, Q4 v0, T5 v0, dan dashboard dasar mengikuti prasyarat |
| 23 sampai 25 November | T4a sampai T4c dan V. Salinan Parquet untuk Q6 dibuat sebelum R3. Tidak melompati pemeriksaan revisi |
| 26 sampai 27 November | Agregat v5, query inti, Redis, analitik dan dashboard. Inventaris hasil yang belum tersedia |
| 28 November | Perbaiki penghalang, nilai H sesuai bukti, bekukan kandidat paket dengan daftar kekurangan |
| 29 November | Pemeriksaan paket, reproduksi terarah, render laporan dan latihan presentasi setelah pengerjaan media diizinkan |
| 30 November | Dokumentasi dikumpulkan sesuai kanal resmi dan manifest versi disimpan |
| Setelah pengumpulan | Perbaikan atau G1, P1, K1 sesuai urutan jika masih ada waktu. Hasil tambahan masuk revisi baru |

Paket pengumpulan tidak menutup kartu yang gagal atau belum dijalankan. Jika jadwal tidak tercapai, catat hasil yang tersedia dan keterbatasan. Pengurangan matriks inti membutuhkan keputusan tersendiri. GDocs dan slide sedang ditunda, sehingga pekerjaan media pada jadwal belum boleh dianggap selesai.

### Minggu 1, 16 sampai 22 November 2026

| Tanggal | Kartu |
|---|---|
| 16 dan 17 November | T0, T1 |
| 17 dan 18 November | T2, T3a |
| 18 sampai 20 November | T3b, T3c (S1, lalu S4, lalu S2 dan S3), M1 siap sebelum S4 |
| 20 dan 21 November | T6 S4 v0 (ukur memori), U1 v0, Q4 v0 |
| 20 sampai 22 November | T5 v0, T6 S1 v0 dengan agregat, T7, D1 kerangka |

Definisi selesai (diperiksa 22 November 2026):

| No | Pemeriksaan | Perintah | Hasil |
|---|---|---|---|
| 1 | S1 sampai S4 v0 ada di Delta dan Parquet | `benchmark/periksa_uas.py --minggu 1` | C20 sampai C24 LULUS untuk keempat skenario |
| 2 | Memori Redis S4 v0 diketahui | `results/ukuran.csv` | Baris `redis` S4 `v0` ada (C42) |
| 3 | Q4 v0 tercatat | `results/q4.csv` | 104 baris `v0` (C46 bagian v0) |
| 4 | Halaman Ringkasan tampil dari S1 v0 | AppTest D1 | D1 kriteria 1 LULUS |
| 5 | Usulan U1 sampai U15 disahkan | `docs/keputusan.md` | Ada keputusan baru (C03) |

### Minggu 2, 23 sampai 29 November 2026

| Tanggal | Kartu |
|---|---|
| 23 dan 24 November | T4a, V mulai |
| 24 sampai 26 November | T4b, T4c (salinan Parquet sebelum R3), U1 tahap r1 sampai r5 |
| 26 dan 27 November | Q6, T5 v5, A1 sampai B4, T6 S1 v5 dengan agregat |
| 26 sampai 28 November | Q1 sampai Q3 (Redis bergantian), Q4 v5, D1 sampai D5 |
| 28 November | H draf, deck gabungan (Project Lead) |

Definisi selesai (diperiksa 29 November 2026):

| No | Pemeriksaan | Perintah | Hasil |
|---|---|---|---|
| 1 | Semua uji inti punya berkas hasil | `benchmark/periksa_uas.py --minggu 2` | C40 sampai C47 LULUS |
| 2 | Delta di v5 pada S1 sampai S4 | Sama | C34 LULUS |
| 3 | Agregat v0 dan v5 lengkap | Sama | C50 sampai C59 LULUS |
| 4 | Dashboard lima halaman | Sama | C70 sampai C76 LULUS |
| 5 | Draf hipotesis | `results/hipotesis.md` | Ada, dibuat skrip (C91) |

### Minggu 3, 30 November sampai 6 Desember 2026

| Tanggal | Kartu |
|---|---|
| 30 November | Pengumpulan paket dokumentasi (D33), presentasi bila jadwal kelas menetapkannya |
| 30 November sampai 2 Desember | Revisi H setelah pengumpulan bila diperlukan, G1 setelah semua uji inti lengkap |
| 3 dan 4 Desember | P1 |
| 5 dan 6 Desember | K1 bila waktu cukup |
| Sepanjang minggu | Revisi laporan per peran setelah versi pengumpulan disimpan |

Definisi selesai implementasi: C90 dan C91 LULUS dan hipotesis dapat ditelusuri. Paket dokumentasi sudah disiapkan sebelum minggu ini menurut D33. G1, P1, K1 yang tidak selesai ditulis sebagai keterbatasan. Revisi setelah pengumpulan tidak mengganti manifest sebelumnya.

### Minggu 4, 7 sampai 13 Desember 2026

Riwayat rencana awal menempatkan laporan final dan tag pada minggu ini. D33 memajukan paket pengumpulan ke 30 November. Minggu ini hanya untuk revisi yang diizinkan dan sisa cadangan, bukan alasan menunda pengumpulan. Tag `uas-final` tetap bergantung pada daftar periksa bagian 11 dan pemeriksa ketat, bukan tanggal kalender.

## 7. Rubrik penilaian hasil kerja peran

Setiap kartu dinilai dengan tiga tingkat. Penilaian ditulis di pull request kartu itu.

| Tingkat | Syarat |
|---|---|
| Diterima | Semua kriteria terima LULUS lewat perintah yang tertulis, uji gagal kartu terbukti GAGAL, log bukti ada dan segar, kode memenuhi semua butir penilaian kode di bawah |
| Perlu perbaikan | Semua angka dan isi data benar, tetapi ada kekurangan yang tidak mengubah hasil: log bukti hilang atau basi, uji unit belum ada, pesan keluaran tidak mengikuti pola `[ LULUS ]`, dokumentasi kurang. Pemilik memperbaikinya paling lama 1 hari |
| Ditolak | Salah satu: angka berbeda dengan acuan dokumen ini, isi data diubah di luar aturan (cleaning, R1 sampai R5), angka `results/` tidak bisa dihasilkan ulang dari skrip, skrip tidak bisa dijalankan dari perintah yang tertulis, kode menulis ke folder atau database milik peran lain tanpa pull request, atau `VACUUM` dijalankan. Juga bila Perlu perbaikan tidak selesai dalam 1 hari |

Penilaian kode:

| No | Butir | Cara memeriksa |
|---|---|---|
| 1 | Pembacaan CSV lewat `common/baca_csv.py` | Tidak ada `spark.read.csv` atau `read.format("csv")` di luar `common/baca_csv.py` (C24 memperluas pemeriksaan `periksa_opsi_baca` UTS) |
| 2 | Aman diulang | Dijalankan dua kali: tanpa `--muat-ulang` ditolak dengan kode keluar 2, dengan `--muat-ulang` hasilnya sama |
| 3 | Tidak menyentuh folder orang lain | `git diff --stat main...<branch>` hanya memuat folder pemilik, kecuali lewat pull request yang disetujui pemilik folder |
| 4 | Ada uji unit | Fungsi murni (tanpa Spark) punya uji di `tests/`. Fungsi Spark punya uji kecil yang dijalankan di container |
| 5 | Kode keluar dan keluaran | Mengikuti pola bagian 3 |
| 6 | Tidak ada angka dikarang | Angka acuan di kode diberi komentar sumbernya (dokumen ini, Lampiran B, atau `docs/angka-acuan.md`) |
| 7 | Konstanta bersama | Jalur, nama kunci, dan nama kolom diambil dari `common/config.py` dan `common/kolom.py`, tidak ditulis ulang |

Penilaian bukti:

| No | Butir | Cara memeriksa |
|---|---|---|
| 1 | Segar | Log bukti lebih baru dari komit terakhir kode penghasilnya (C99, pola `periksa_kesegaran` UTS) |
| 2 | Bisa diulang | Peninjau menjalankan perintah kartu dari clone bersih dan mendapat angka acuan yang sama. Angka waktu boleh berbeda, angka isi data tidak |
| 3 | Lengkap | Log memuat kepala (tanggal, peran, komit, perintah) dan kesimpulan |

## 8. Spesifikasi pemeriksa otomatis `benchmark/periksa_uas.py`

Kerangka C01 ditulis pada T0 sesuai persetujuan Project Lead 20 November 2026. Pemeriksaan lainnya ditulis pada kartu V dan mengikuti pola `benchmark/periksa_penutupan.py`: fungsi per pemeriksaan yang mengembalikan daftar `(nama, lulus, rincian)`, cetakan `[ LULUS ]` dan `[ GAGAL ]`, kesimpulan, kode keluar 0 atau 1.

Antarmuka:

```
python benchmark/periksa_uas.py                     # pemeriksaan berkas di repositori saja, tanpa Docker
python benchmark/periksa_uas.py --minggu 1          # pemeriksaan definisi selesai minggu 1
python benchmark/periksa_uas.py --cek C20 C21       # pemeriksaan tertentu
python benchmark/periksa_uas.py --data              # ikut memeriksa tabel HDFS dan Redis (perlu docker compose)
python benchmark/periksa_uas.py --ketat             # bukti basi dianggap GAGAL
```

Pemeriksaan berkas berjalan di komputer dengan pustaka standar saja. Pemeriksaan bertanda "data" menjalankan skrip kecil di container `spark` lewat `docker compose exec -T spark`, seperti `--jalankan-ulang` di `periksa_penutupan.py`.

| Cek | Jenis | Isi pemeriksaan | Kartu |
|---|---|---|---|
| C01 | Berkas | `KOLOM_BERSIH` 23 nama dengan urutan bagian 2.1, `REDIS_DB_UAS` bernilai 1, `FAKTOR_SKENARIO` sesuai | T0 |
| C02 | Data | Lima container punya `Memory` dan `NanoCpus` sama | T0 |
| C03 | Berkas | `docs/mesin.md` ada dengan butir wajib, keputusan pengesahan U1 sampai U15 ada | T0 |
| C10 | Berkas | `data/generated/s1.csv`: kriteria T1 nomor 1 sampai 9 | T1 |
| C11 | Berkas | Kolom teks `s1.csv` sama dengan CSV mentah per `event_id`, termasuk 7 record multiline | T1 |
| C12 | Berkas | CSV S2 sampai S4: kriteria T2 nomor 1 sampai 10 | T2 |
| C13 | Data | SHA-256 dan ukuran empat CSV di HDFS sama dengan lokal | T3a |
| C20 | Data | Delta v0 per skenario: jumlah, riwayat, skema, partisi, baris asli, korban | T3b |
| C21 | Data | Delta v0 sama dengan CSV sumber (`exceptAll` dua arah) | T3b |
| C22 | Data | `hdfs fsck /glc/uas` tanpa blok under-replicated | T3b, T3c, U1 |
| C23 | Data | Parquet v0: pemeriksaan C20 untuk Parquet | T3c |
| C24 | Berkas dan data | Parquet sama dengan Delta v0, dan semua pembacaan CSV lewat `common/baca_csv.py` | T3c |
| C30 | Data | Jumlah baris koreksi per skenario dan putaran (T4a kriteria 1 sampai 5) | T4a |
| C31 | Data | R1 S1 (negara pengisi dan 54 sisa), setiap koreksi mengubah nilai, `event_id` unik, deterministik | T4a |
| C32 | Data | Varian terkumpul hanya `tahun = 2010` | T4a |
| C33 | Berkas | `docs/hasil-revisi.md` cocok dengan C30 | T4a |
| C34 | Data | Riwayat Delta v0 sampai v5, `numTargetRowsUpdated`, tanpa VACUUM | T4b |
| C35 | Data | Isi Delta v5 (R1, R2, R4) dan v0 tetap terbaca | T4b |
| C36 | Data | Parquet setara Delta v5, jumlah baris, jalur antara bersih | T4c |
| C37 | Data | Partisi yang tidak terkena tidak berubah waktu ubahnya | T4c |
| C40 | Berkas | `results/load.csv` lengkap dan konsisten (L1) | L1, T3b, T3c, T6 |
| C41 | Berkas | `results/q5.csv` lengkap dan cocok dengan T4a | Q5, T4b, T4c |
| C42 | Berkas | `results/ukuran.csv` lengkap, Delta tidak mengecil, rasio benar | U1, T6 |
| C43 | Berkas | Log Q1 sampai Q3 memuat pemeriksaan jawaban sama di tiga storage untuk S1 sampai S4 | Q1 sampai Q3 |
| C44 | Berkas | `results/q1_q3.csv`: 480 baris hangat, 96 dingin, startup ada, semua `ms` positif | Q1 sampai Q3 |
| C45 | Berkas | `results/docker_stats/`: berkas per sesi, kerapatan sampel, empat container, tanpa dashboard | M1 |
| C46 | Berkas dan data | `results/q4.csv` 208 baris, hasil v0 f kali S1, Delta sama dengan Parquet | Q4 |
| C47 | Berkas dan data | `results/q6.csv` lengkap, Delta sama dengan Parquet, cocok dengan koreksi R3 sampai R5 | Q6 |
| C50 | Berkas | `analitik/cek_agregat.py` LULUS dan angka kunci v0 | T5 |
| C51 | Data | Agregat v5 sama dari Delta dan Parquet, B3 sesuai | T5 |
| C52 | Data | Agregat v0 dari S4 dengan filter baris asli sama dengan S1 | T5 |
| C53 | Berkas | Grafik A1 sampai B4 ada | T5 |
| C54 sampai C59 | Berkas | Kriteria A1 sampai B4 (C54 A1 dan A2, C55 A3 dan A4, C56 A5, C57 B1 dan B2, C58 B3, C59 B4) | A1 sampai B4 |
| C60 | Data | Kunci Redis per skenario dan versi: jumlah `ev`, `ZCARD`, `country`, isi acak, `glc:current` | T6 |
| C61 | Data | Kunci agregat S1 v0 (ID 355 dan 1697, `kubus` 4341, `akurasi` 569) | T6 |
| C62 | Data | Database 0 tidak berubah selama muat UAS (bandingkan `DBSIZE` yang dicatat log sebelum dan sesudah) | T6, P1 |
| C70 | Data | AppTest lima halaman tanpa pengecualian, pilihan versi | T7 |
| C71 | Berkas | Tidak ada perintah tulis Redis di `dashboard/`, koneksi database 1 | T7 |
| C72 sampai C76 | Data | Kriteria D1 sampai D5 | D1 sampai D5 |
| C80 | Berkas | `results/gagal_tulis.md` dan log G1 | G1 |
| C81 | Berkas | `results/pemulihan.csv` lengkap, database 0 aman | P1 |
| C82 | Berkas | `results/konkurensi.csv` lengkap dan konsisten | K1 |
| C90 | Berkas | Persentil di `ringkasan.csv` sama dengan hitungan ulang dari berkas mentah | H |
| C91 | Berkas | `hipotesis.md` dan `ringkasan.csv` bisa dibuat ulang tanpa beda, setiap H punya status | H |
| C98 | Berkas | `results/` hanya berisi berkas yang disebut bagian 2.4, tanpa berkas lain | Semua |
| C99 | Berkas | Kesegaran setiap log `docs/bukti/uas/` terhadap kode penghasilnya. Peringatan biasa, GAGAL dengan `--ketat` | Semua |

`--minggu 1` menjalankan C01 sampai C24, C42 bagian Redis S4 v0, C46 bagian v0, C72 kriteria 1. `--minggu 2` menjalankan semua pemeriksaan inti (C01 sampai C76, C98, C99). Cadangan C80 sampai C82 hanya dijalankan kalau berkasnya ada dan dilaporkan "tidak dikerjakan" bila tidak ada, bukan GAGAL.

Setiap cek punya uji di `tests/test_periksa_uas.py` dengan dua kasus: berkas atau data benar harus LULUS, dan kerusakan dari uji gagal kartu harus GAGAL. Pola ini sama dengan `tests/test_periksa_penutupan.py`.

### 8.1 Pemeriksaan dokumentasi tambahan D33

Status: spesifikasi untuk kartu V, belum tersedia pada kerangka pemeriksa C01. DOC01 sampai DOC06 tidak menggantikan C01 sampai C99 dan tidak boleh dipakai sebagai bukti bahwa uji storage sudah dijalankan.

| Kode | Pemeriksaan | Bukti dan cara menilai | Uji gagal |
|---|---|---|---|
| DOC01 | Keputusan, jadwal, dan pertentangan sumber | D33, bagian 6 dan 13, tenggat 30 November, X01 sampai X05. Periksa dokumen dan status penundaan eksternal | Jadwal hanya memiliki finalisasi Desember tanpa paket 30 November |
| DOC02 | Eksekusi paralel Spark | Metadata dan hasil P02, bukti task dan stage, tinjauan hubungan dengan rencana eksekusi | Hanya `explain` tanpa action dan bukti eksekusi |
| DOC03 | Interpretasi A1 sampai B4 | Semua entri `docs/analisis-uas.md` punya sumber hasil, cakupan, interpretasi, batas, dan peninjau | Narasi menganggap record S4 sebagai kejadian nyata, atau salah satu entri belum memiliki hasil |
| DOC04 | Cakupan dashboard | AppTest sumber dan label versi, filter dan fixture data kosong, bukti visual dan tinjauan teks | Label v5 membaca fixture v0, atau hasil kosong ditampilkan sebagai nol |
| DOC05 | Lifecycle, 5V, pemanfaatan dan tata kelola | `docs/lifecycle-uas.md` dan laporan. Tinjau setiap tahap, sumber dataset, batas keamanan dan interpretasi | Tahap pemanfaatan hilang atau database terpisah disebut kontrol akses pengguna |
| DOC06 | Paket pengumpulan | Manifest pada `docs/paket-pengumpulan-uas.md`, berkas aktual dan hash, jumlah halaman hasil render, durasi latihan, sumber angka, versi video | Satu berkas atau rujukan angka hilang, media belum diperiksa, atau manifest menyebut hash yang berbeda |

Pemeriksa V akan menyediakan `--paket` untuk DOC01 sampai DOC06. Kode keluar 0 hanya jika semua syarat paket terpenuhi. Bukti belum ada atau tinjauan manusia belum selesai menghasilkan BELUM TERBUKTI dan kode keluar 1, bukan lulus berdasarkan keberadaan judul dokumen. Struktur dan hash dapat diperiksa otomatis, kebenaran makna narasi tetap ditinjau manusia dengan nama peninjau, tanggal, dan hash berkas yang ditinjau.

Mode `--ketat` tetap memerlukan pemeriksaan implementasi inti dan dokumentasi. Paket dengan kekurangan eksperimen yang dinyatakan jujur boleh siap dikumpulkan jika DOC01 sampai DOC06 terpenuhi, tetapi `--ketat` harus tetap gagal bila satu uji inti belum terbukti. Kedua status dicetak terpisah. Uji unit wajib membuktikan kasus ini, serta perubahan berkas sesudah tinjauan membuat bukti tinjauan tidak lagi segar. Perintah `--paket` dan `--ketat` ini masih spesifikasi, bukan fitur yang sudah diimplementasikan pada T0.

## 9. Aturan pengambilalihan (usulan U12)


D12 menyatakan Project Lead tidak menulis kode peran lain, dan D20 hanya berlaku untuk branch `docs/keputusan-ulang`. Pengambilalihan di UAS karena itu memakai aturan sendiri.

Tanda keterlambatan:

| No | Tanda | Dianggap terlambat bila |
|---|---|---|
| 1 | Tidak ada komit | Tidak ada komit di branch kartu sampai 2 hari setelah tanggal mulai kartu |
| 2 | Tenggat lewat | Kartu belum Diterima 1 hari setelah tenggatnya |
| 3 | Penilaian | Kartu berstatus Ditolak, atau Perlu perbaikan yang tidak selesai 1 hari |
| 4 | Jalur kritis | Kartu di jalur kritis (bagian 1.4) belum Diterima pada tenggatnya. Untuk kartu ini tanda 2 tidak menunggu 1 hari |

Langkah:

1. Project Lead mengirim pemberitahuan di grup chat yang menyebut kode kartu, tanda keterlambatan, dan tenggat baru 1 hari.
2. Kalau tenggat baru lewat, pengganti pada tabel bagian 1.2 mengambil alih. Kalau pengganti juga sedang memegang kartu di jalur kritis atau tidak menjawab dalam 1 hari, Project Lead yang mengambil alih. Untuk kartu di jalur kritis, Project Lead boleh langsung mengambil alih tanpa menunggu pengganti.
3. Pengambilalihan dicatat sebagai keputusan baru di `docs/keputusan.md` dengan isi: kode kartu, pemilik awal, pengambil alih, tanda keterlambatan dan tanggalnya, dan berkas yang ditulis. Contoh: "D3x. Kartu T4c (tulis ulang partisi Parquet) diambil alih Project Lead dari Performance Analyst karena tenggat 26 November lewat tanpa komit. Berkas `parquet/revisi.py`, `parquet/salin_versi.py`, `tests/test_parquet_revisi.py`. Performance Analyst tetap pemilik folder dan meninjau."
4. Pekerjaan dilakukan di branch `ambil/<kode-kartu>` dari `main` terbaru. Semua kriteria terima dan uji gagal dijalankan di lingkungan bawaan (`UAS_ROOT=/glc/uas`, `AGREGAT_ROOT=/glc/agregat`, `REDIS_DB_UAS=1`), sehingga angka dan log bukti di `main` dibuat oleh kode di `main`.
5. Pesan komit menyebut nomor keputusan, misalnya `feat(parquet): revisi partisi R1 sampai R5 (diambil alih, D3x)`.
6. Pull request ditinjau satu anggota lain (aturan kerja tab Pembagian Peran bagian 6) dan dinilai dengan rubrik bagian 7, sama seperti pekerjaan pemilik.
7. Kalau pemilik awal kemudian menyerahkan pekerjaannya sendiri, yang dipakai adalah yang lebih dulu Diterima. Yang lain disimpan di branch dan tidak digabung.

## 10. Risiko dan cadangan

Risiko tambahan D33: laporan belum siap 30 November, bukti eksekusi hanya berupa rencana, dashboard salah label versi, atau interpretasi melewati cakupan katalog. Mitigasi dan kriteria gagal ada pada P02 sampai P07 di `docs/rencana-penyesuaian-uas-19-11-2026.md`. Median dan grafik tambahan ditunda. Instrumentasi Spark tidak boleh mengubah interval benchmark diam-diam. Paket pengumpulan mencatat kekurangan, bukan menghapusnya dari matriks inti.

### 10.1 Risiko

| Risiko | Tanda | Tindakan | Batas penurunan rencana |
|---|---|---|---|
| Memori Redis S4 melebihi batas. Perkiraan: Redis UTS memakai 26,86 MB untuk 11.033 baris dengan 31 kolom (`docs/bukti/struktur_penyimpanan.log`), naik linear sekitar 2,7 GB untuk S4 dengan pemetaan UTS. Pemetaan ringkas diperkirakan lebih kecil, belum diukur | `used_memory` mendekati 3,5 GB saat muat S4 v0 di minggu 1 | Hentikan muat (T6 langkah 7). Kurangi field `ev` (hapus `judul` dari HASH dan ambil judul dari agregat `a4`) lalu ukur ulang | Kalau masih melebihi pada 21 November: Redis dimuat sampai S3, S4 Redis dilaporkan sebagai temuan, H5 tidak didukung |
| Disk penuh. Perkiraan: CSV S4 sekitar 850 MB (Rancangan Tabel 5), `data/generated/` S2 sampai S4 sekitar 1,4 GB, tabel Delta dan Parquet S4 masing-masing sekitar 400 MB v0 (linear dari 4,2 MB dan 4,1 MB di S1, `docs/struktur-penyimpanan.md`) ditambah file lama Delta. Ruang bebas 13 November 2026: C 43 GB, D 69 GB. Data HDFS berada di disk VM WSL2 | Ruang bebas disk tempat VM WSL2 di bawah 15 GB | Catat ukuran setiap putaran (U1). Hapus tabel sementara Q5 dan G1 segera. Jangan menjalankan VACUUM | Kalau ruang bebas di bawah 10 GB: hentikan varian terkumpul untuk S3 dan laporkan S2 dan S4 saja |
| Spark kekurangan memori pada S4 | Job gagal dengan `OutOfMemoryError` atau container `spark` keluar dengan kode 137 | Turunkan `SHUFFLE_PARTITIONS` tidak membantu memori driver. Hindari `collect()` besar, pakai `toLocalIterator`. Kalau tetap gagal, naikkan `BATAS_RAM` untuk semua layanan dan catat (bagian 4) | Kalau S4 tetap gagal pada 21 November: S4 hanya untuk L1, U1, Q4, dan Q5 dan Q6 memakai S2 dan S3 |
| Jumlah batas memori melebihi VM. Lima layanan x 4 GB = 20 GB, VM WSL2 sekitar 15,4 GiB (pengukuran demo UTS, dicatat di `docs/mesin.md`) | Container mati dengan kode 137 tanpa melewati batasnya sendiri | Saat benchmark, dashboard mati sehingga batas total 16 GB. Naikkan memori VM lewat `.wslconfig` bila perlu dan catat di `docs/mesin.md` | Tidak ada. Harus beres di minggu 1 |
| Isi HDFS hilang (D15). Konfigurasi D15 lama kehilangan data ketika container dihapus. Pada D31, risiko utama adalah volume terhapus atau rusak | `datanode` berstatus `Exited (0)` dan `/glc` kosong | Jalur bangun ulang bagian 10.2. Jangan mematikan komputer selama minggu 1 dan 2 tanpa perlu. Coba volume HDFS di T0 (U13) | Kalau terjadi setelah 27 November: bangun ulang hanya S1 dan S4 |
| Waktu tidak cukup sampai 30 November | Uji inti minggu 2 belum punya berkas hasil pada 27 November | Cadangan G1, P1, K1 ditunda. Presentasi memakai hasil yang ada. Kekurangan ditulis sebagai keterbatasan | Urutan potong: K1, P1, G1, varian terkumpul S3, cache dingin S2 dan S3 |
| Dashboard memengaruhi pengukuran | CPU naik saat uji berjalan, M1 mencatat container dashboard | Dashboard hanya dinyalakan di luar sesi benchmark (C45) | Sesi yang tercemar diulang |
| Tafsir analitik keliru | Tren dibaca sebagai kenaikan kejadian nyata | B2 ditampilkan berdampingan dengan A1 di dashboard dan laporan, tanpa klaim sebab-akibat | Tidak ada |
| Hasil tidak stabil antar ulangan | p95 jauh di atas p50 | Aturan percobaan menyimpang (bagian 4) | Tidak ada |
| Kunci UTS terhapus | `redis-cli -n 0 DBSIZE` berubah | UAS hanya di database 1 (U5). Kalau terjadi, jalankan ulang `python redis/loader.py` (UTS) | Tidak ada |
| Anggota tidak melapor, seperti di UTS (`docs/risiko.md`) | Tanda keterlambatan bagian 9 | Aturan pengambilalihan bagian 9 | Tidak ada |

### 10.2 Jalur bangun ulang data UAS

Dipakai bila isi HDFS hilang. Redis database 1 tetap ada karena memakai volume `redis_data`, tetapi ikut dimuat ulang supaya sesuai dengan Delta yang baru.

```
docker compose down
docker compose up -d
python scripts/salin_ke_hdfs.py
python scripts/salin_skenario_ke_hdfs.py --skenario semua
docker compose exec -T spark python delta/muat_skenario.py --skenario s1
docker compose exec -T spark python parquet/muat_skenario.py --skenario s1
docker compose exec -T spark python scripts/data/revisi.py --skenario s1 --putaran semua
docker compose exec -T spark python delta/revisi.py --skenario s1 --putaran r1
docker compose exec -T spark python delta/revisi.py --skenario s1 --putaran r2
docker compose exec -T spark python parquet/revisi.py --skenario s1 --putaran r1
docker compose exec -T spark python parquet/revisi.py --skenario s1 --putaran r2
docker compose exec -T spark python parquet/salin_versi.py --skenario s1
docker compose exec -T spark python delta/revisi.py --skenario s1 --putaran r3
docker compose exec -T spark python parquet/revisi.py --skenario s1 --putaran r3
```

Lanjutkan sampai R5 dan ulangi untuk S2 sampai S4. CSV skenario di `data/generated/` tidak hilang karena berada di komputer, jadi generator tidak perlu diulang. Angka di `results/` yang sudah tercatat tetap sah karena tabelnya dibangun ulang dengan skrip dan masukan yang sama, kecuali U1 tahap yang tabelnya dibangun ulang (diukur ulang dan diberi `catatan`). Perkiraan waktu bangun ulang semua skenario 1 sampai 2 jam, diisi dari pengukuran pertama.

## 11. Daftar periksa penutupan UAS

D33 menambahkan DOC01 sampai DOC06 di bagian 8.1. Status paket pengumpulan dicatat di `docs/paket-pengumpulan-uas.md` dan terpisah dari status penutupan implementasi. GDocs dan slide ditunda atas arahan Project Lead, sehingga bukti media yang belum diperiksa tetap terbuka. Tag `uas-final` hanya dipasang setelah seluruh syarat implementasi dan dokumentasi terpenuhi serta tindakan Git diizinkan.

Mengikuti tab UAS Tabel 17, ditambah perintah pemeriksaannya.

| No | Syarat | Bukti dan perintah | Diperiksa oleh |
|---|---|---|---|
| 1 | Semua uji inti punya berkas hasil | `python benchmark/periksa_uas.py --minggu 2` LULUS | Performance Analyst |
| 2 | Delta di v5 pada S1 sampai S4 | C34 | Storage Engineer B |
| 3 | Agregat v0 dan v5 lengkap untuk A1 sampai B4 | C50 sampai C59, isi `/glc/agregat` dan `results/analitik/` | Performance Analyst |
| 4 | Dashboard berjalan dari README dan menampilkan lima halaman | C70 sampai C76 dan tangkapan layar | Storage Engineer A |
| 5 | H1 sampai H5 dinilai dengan kriteria bagian 5 | C91, `results/hipotesis.md` | Performance Analyst |
| 6 | Setiap angka di laporan dan slide bisa ditelusuri ke berkas di `results/` | Lampiran penelusuran laporan, satu baris per angka | Project Lead dan QA |
| 7 | Keterbatasan dan cadangan yang tidak dikerjakan tertulis | Bagian keterbatasan laporan | Data Collection Engineer |
| 8 | Sisa UTS tertutup | Tag `uts-siap-uji` dan `docs/bukti/uji_gate1_clone_baru.log` (sudah, D29) | Project Lead dan QA |
| 9 | Deck gabungan selesai | Berkas slide | Project Lead dan QA |
| 10 | README memuat cara mengulang hasil UAS dan menjalankan dashboard | README bagian baru diuji dari clone bersih, log `docs/bukti/uas/README_dari_nol.log` | Project Lead dan QA |
| 11 | Pemeriksa ketat lulus | `python benchmark/periksa_uas.py --ketat` LULUS, `python benchmark/periksa_penutupan.py --ketat` (UTS) tetap LULUS | Project Lead dan QA |
| 12 | Tag `uas-final` | Setelah semua perubahan digabung ke `main`: `git checkout main`, `git pull`, pemeriksaan nomor 11, lalu `git tag -a uas-final -m "UAS final"` dan `git push origin uas-final` | Project Lead dan QA |

## 12. Lampiran

### Lampiran A. Jejak keputusan dan isi yang dipakai

| Isi di dokumen ini | Sumber |
|---|---|
| Lingkup UAS, skenario, cadangan G1 P1 K1, analitik tanpa prediktif, dashboard Streamlit, satu DataNode, H5 dari L1 dan U1, S4 di minggu 1 | D28, tab UAS Tabel 2 |
| Gate 1 dan tag UTS selesai | D29, `docs/gate-uts.md` |
| UTS hanya penyimpanan, cleaning dan R1 R2 di UAS | D1, D17, D27 |
| Semua kolom teks di UTS, `tahun` hanya partisi | D2, D3 |
| Kosong menjadi null, tidak disimpan di HASH | D4 |
| Pemetaan Redis ringkas di UAS | D5, D23 |
| Rumus `event_id` salinan, S2 ke UAS | D16, Rancangan bagian 3 |
| Prototipe `generate.py` dipertahankan untuk UAS | D18 |
| `glc:current` ditulis paling akhir | D22 |
| Batas 4 GB dan 2 CPU sama untuk semua layanan | D24 |
| Replikasi HDFS 1 | D25 |
| HDFS memakai volume sejak penerapan UAS | D31 menggantikan D15 untuk konfigurasi baru |
| Project Lead tidak menulis kode peran lain | D12, pengecualian D19 dan D20 |
| Pembanding independen dengan pustaka standar | D13 |
| Kolom data bersih | Rancangan bagian 6, tab UAS Tabel 4 |
| Putaran R1 sampai R5 dan proporsinya | Rancangan Tabel 6 |
| Beban kerja Q1 sampai Q6 | Rancangan Tabel 10, tab UAS Tabel 8 |
| Metrik | Rancangan Tabel 11 |
| Kunci Redis | Rancangan Tabel 9, tab UAS Tabel 6 |
| Halaman dashboard | Tab UAS Tabel 7 |
| Hipotesis | Rancangan bagian 7, tab UAS Tabel 9 |
| Jadwal | Tab UAS bagian H |
| Pengganti peran | Tab Pembagian Peran Tabel 4 |
| Struktur folder `scripts/data/` untuk generator dan revisi | Tab Pembagian Peran bagian 6 |
| Ukuran tabel dan memori Redis S1 | `docs/struktur-penyimpanan.md`, `docs/bukti/struktur_penyimpanan.log` |
| Durasi muat S1 (Delta 32 detik, Parquet 15 detik, Redis 20 detik) | `docs/bukti/uji_gate1_clone_baru.log` |
| Ruang disk 13 November 2026 | Tab UAS Tabel 16 |

Isi branch `plan/reserve` yang diperiksa: berkas UTS (muat, baca keluar, loader, ekspor, pembanding, bukti), `docs/rencana-cadangan.md`, dan `docs/laporan-progres-uts.md`. Tidak ada kode UAS di sana selain `scripts/data/generate.py`, yang sudah ada di `main`. Yang bisa dipakai ulang: pola uji dan pola bukti. Yang bertentangan dengan keputusan terbaru: nomor D20 sampai D23 di `plan/reserve` berbeda dengan `main` (sudah dicatat di `docs/ringkasan-uts.md`), dan `docs/pekerjaan-uas.md` versi branch itu masih menyebut "skema 33 kolom di `baca_csv.py`" dan R1 R2 menunggu konfirmasi, keduanya sudah digantikan D27, D28, dan bagian 2.1.

### Lampiran B. Angka acuan dan cara menghitung ulang

Semua angka acuan di dokumen ini dihitung dari `data/raw/Global_Landslide_Catalog_Export_rows.csv` (SHA-256 `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04`) dengan skrip di bawah, pada 13 November 2026. Skrip hanya memakai pustaka standar dan berjalan sekitar 20 detik. Simpan sebagai berkas sementara di luar repositori lalu jalankan dengan jalur CSV sebagai argumen.

| Angka | Nilai | Dipakai di |
|---|---|---|
| Baris, `event_id` unik, rentang `event_id` | 11.033, 11.033, 1 sampai 11.221 | 2.2, T1, T2 |
| `event_date` cocok pola `MM/dd/yyyy hh:mm:ss AM/PM` | 11.033 | T1 |
| Jumlah tahun, 2007 sampai 2017 | 21, 10.988 | T1, T3b, B2, D4 |
| Per tahun | 1988: 1, 1993: 1, 1995: 1, 1996: 2, 1997: 10, 1998: 12, 2003: 2, 2004: 1, 2005: 2, 2006: 13, 2007: 412, 2008: 553, 2009: 423, 2010: 1.536, 2011: 1.324, 2012: 794, 2013: 1.132, 2014: 1.035, 2015: 1.341, 2016: 1.183, 2017: 1.255 | T1, A1, D1 |
| Per bulan | 01: 968, 02: 805, 03: 987, 04: 843, 05: 796, 06: 988, 07: 1.294, 08: 1.149, 09: 887, 10: 736, 11: 643, 12: 937 | T1, A2, D3 |
| Korban | Terisi 9.648, total 31.061, terbesar 5.000, lebih dari 0 2.442, nol 7.206 | T1, T2, B1, D1 |
| Cedera terisi | 5.359 | T1 |
| `country_code` | 140 kode, kosong 1.562. `country_name` 141 nama karena kode CZ punya dua nama (Czech Republic, Czechia) | T6, D2 |
| Kode teratas v0 | US 2.992, IN 1.265, PH 675, NP 481, CN 426 | A3, D2 |
| Negara ID | 355 baris, korban 1.697 | T6, D2 |
| `event_import_source` | glc 9.379, kosong 1.563, test 90, satu nilai teks lain 1 baris | T4a, B3 |
| 11 teratas korban | 4924: 5000, 6009: 2100, 2218: 1765, 1078: 491, 4652: 430, 2989: 424, 1538: 388, 2990: 378, 10790: 329, 10029: 312, 7343: 280 | A4, Q2, D2 |
| Pemicu teratas | downpour 4.680, rain 2.592, unknown 1.691, continuous_rain 748, tropical_cyclone 561, kosong 23 | A5 |
| `location_accuracy` | 5km 3.178, 1km 2.185, 25km 1.470, 10km 1.435, exact 1.386, 50km 794, unknown 542, 100km 25, 250km 16, kosong 2 | B4, T5 |
| Kombinasi `kubus` (kode kosong `XX`, kategori dan pemicu kosong `kosong`) | 4.341 | T5, T6 |
| Kombinasi kode dan akurasi | 569 | T5, T6, B4 |
| Kombinasi tahun dan kategori (Q4) | 112 | Q4, T5 |
| Sumber berbeda per tahun | 2007: 230, 2008: 300, 2009: 235, 2010: 605, 2011: 540, 2012: 316, 2013: 462, 2014: 524, 2015: 636, 2016: 668, 2017: 700 | B2, D4 |
| R1 (100 km, seri dipecah `event_id` terkecil) | Terisi 1.508, tetap kosong 54. Pengisi teratas US 613, IN 235, NP 67, CA 60, ID 55. Per jari-jari: 25 km 1.222, 50 km 1.395, 100 km 1.508, 200 km 1.547 | T4a, T4b, B3 |
| Kode teratas setelah R1 | US 3.605, IN 1.500, PH 728, NP 548, CN 458, ID 410 (dihitung dari angka v0 ditambah pengisi R1) | T4b, A3 |
| Baris koreksi R2 sampai R5 per skenario | Dihitung dari jumlah baris dengan rumus T4a | T4a |
| Kosong per kolom | `docs/angka-acuan.md` dan `KOSONG_ACUAN` di `delta/muat_raw.py` | 2.1, T1 |

```python
import collections
import csv
import math
import sys

P = sys.argv[1]
R = list(csv.DictReader(open(P, encoding="utf-8", newline="")))
print("baris", len(R))
tahun = collections.Counter(r["event_date"][6:10] for r in R)
print("jumlah tahun", len(tahun), "2007 sampai 2017", sum(v for k, v in tahun.items() if "2007" <= k <= "2017"))
print("per tahun", sorted(tahun.items()))
print("per bulan", sorted(collections.Counter(r["event_date"][0:2] for r in R).items()))
f = [int(r["fatality_count"]) for r in R if r["fatality_count"] != ""]
print("korban terisi", len(f), "total", sum(f), "lebih dari 0", sum(1 for x in f if x > 0), "nol", f.count(0))
print("injury terisi", sum(1 for r in R if r["injury_count"] != ""))
kode = collections.Counter(r["country_code"] or "XX" for r in R)
print("negara teratas", kode.most_common(6))
print("test", sum(1 for r in R if r["event_import_source"] == "test"))
top = sorted(((int(r["fatality_count"]), r["event_id"]) for r in R if r["fatality_count"] != ""), key=lambda x: (-x[0], x[1]))
print("top 11", top[:11])
kubus = {(r["event_date"][6:10], r["event_date"][0:2], r["country_code"] or "XX",
          r["landslide_category"] or "kosong", r["landslide_trigger"] or "kosong") for r in R}
print("kubus", len(kubus))
print("akurasi", len({(r["country_code"] or "XX", r["location_accuracy"] or "kosong") for r in R}))
print("sumber per tahun", {y: len({r["source_name"] for r in R if r["event_date"][6:10] == y}) for y in sorted(tahun) if y >= "2007"})
print("Q3 ID", sum(1 for r in R if r["country_code"] == "ID"),
      sum(int(r["fatality_count"]) for r in R if r["country_code"] == "ID" and r["fatality_count"] != ""))

# R1: negara dari kejadian terdekat yang punya negara, jarak haversine paling jauh 100 km,
# seri jarak dipecah dengan event_id terkecil
RB = 6371.0088
ada = [(math.radians(float(r["latitude"])), math.radians(float(r["longitude"])), int(r["event_id"]), r["country_code"])
       for r in R if r["country_code"] != ""]
isi = collections.Counter()
jarak = []
for r in R:
    if r["country_code"] != "":
        continue
    a, b = math.radians(float(r["latitude"])), math.radians(float(r["longitude"]))
    terbaik = None
    for la, lo, eid, kd in ada:
        h = math.sin((la - a) / 2) ** 2 + math.cos(a) * math.cos(la) * math.sin((lo - b) / 2) ** 2
        d = 2 * RB * math.asin(math.sqrt(h))
        kunci = (d, eid)
        if terbaik is None or kunci < terbaik[0]:
            terbaik = (kunci, kd)
    jarak.append(terbaik[0][0])
    if terbaik[0][0] <= 100:
        isi[terbaik[1]] += 1
print("R1 terisi", sum(isi.values()), "tetap kosong", sum(1 for r in R if r["country_code"] == "") - sum(isi.values()))
print("R1 negara pengisi teratas", isi.most_common(5))
print("R1 per jari-jari km", {km: sum(1 for d in jarak if d <= km) for km in (25, 50, 100, 200)})
```

Angka yang tidak dihitung skrip di atas: jumlah per `location_accuracy`, kategori, dan pemicu dihitung dengan `collections.Counter` pada kolom yang sama, dan kombinasi Q4 dengan himpunan pasangan `(tahun, landslide_category or "kosong")`.

## 13. Pertentangan antarsumber

Dicatat sesuai aturan dokumen ini. Yang dipakai adalah keputusan bernomor tertinggi atau, bila tidak ada keputusan, pilihan yang diberi tanda usulan. Tidak ada yang dipecahkan diam-diam.

| No | Sumber yang bertentangan | Isi | Yang dipakai dokumen ini |
|---|---|---|---|
| 1 | Rancangan Tabel 6 dan tab UAS Tabel 4 dibanding hasil hitung | Rancangan menyebut R1 menyentuh 1.562 baris S1 (156.200 di S4), padahal aturan "terdekat dalam 100 km" yang ditulis Rancangan sendiri hanya mengisi 1.508 baris dan 54 baris tidak punya tetangga bernegara dalam 100 km | Aturan Rancangan dijalankan apa adanya: 1.508 baris, 54 tetap kosong. Angka 1.562 dianggap jumlah baris kandidat, bukan baris yang berubah. Perlu disahkan bersama U6 |
| 2 | Rancangan Tabel 10 dan tab UAS Tabel 8 dibanding Rancangan H3 dan partisi | Q5 terkumpul disebut "per negara", padahal tabel dipartisi per tahun sehingga koreksi satu negara tetap tersebar di semua partisi. H3 sendiri menyebut "per negara atau tahun" | Varian terkumpul memakai satu tahun (2010), usulan U7. `--varian` tetap bisa diubah ke negara bila Project Lead memilih tetap mengikuti tab |
| 3 | Tab UAS bagian H dan L dibanding isi tab sekarang | Kalimat pembuka tab menyebut "Bagian A sampai L", minggu 1 menyebut "Tutup sisa UTS" dan minggu 4 menyebut "Tabel 18", padahal bagian I sudah dihapus dan daftar periksa sekarang Tabel 17 | Dokumen ini memakai isi tab sekarang. Rujukan di tab perlu dirapikan Project Lead |
| 4 | Tab UAS Tabel 16 versi 13 November dibanding versi sekarang | Baris "Anggota berhalangan" (saling menggantikan antarperan) sudah dihapus dari tab | Pengganti mengikuti tab Pembagian Peran Tabel 4, ditambah Project Lead sebagai pengambil alih terakhir (bagian 9) |
| 5 | Rancangan Tabel 9 dan tab UAS Tabel 6 dibanding kunci UTS | `glc:v0:*` UAS bertabrakan dengan `glc:v0:event:*` dan `glc:v0:z:fatality` UTS di database yang sama, dan pemuat UTS menghapus semua `glc:v0:*` (D22) | Kunci UAS di database 1, usulan U5. Nama kunci tidak diubah |
| 6 | Rancangan Tabel 9 dibanding tab UAS Tabel 5 (A4) | HASH `ev` di Rancangan tidak memuat judul, padahal A4 menampilkan `event_title` | Field `judul` ditambahkan, usulan U5. Kalau memori S4 tidak cukup, judul diambil dari agregat `a4` (bagian 10.1) |
| 7 | Rancangan bagian 7 (H5 "beberapa menit", K1 bagian beban kerja) dibanding D28 | Rancangan menjadikan konkurensi dan pemulihan Redis bagian uji utama, D28 menjadikannya cadangan | D28 |
| 8 | `docs/pekerjaan-uas.md` versi `plan/reserve` dan `docs/kontrak-teknis.md` bagian 6 dibanding tab UAS Tabel 4 | Versi lama menyebut skema 33 kolom (31 asli ditambah dua kolom sintetis), tab UAS memakai kolom Rancangan bagian 6 ditambah `bulan` | 23 kolom bagian 2.1 (Rancangan bagian 6 dan tab UAS), usulan U1 |
| 9 | D15 dibanding kebutuhan UAS | HDFS tanpa volume cocok untuk UTS (muat ulang murah), tetapi di UAS tabel S4 v5 mahal dibangun ulang | D31 mengesahkan volume setelah percobaan U13. Jalur bangun ulang bagian 10.2 hanya untuk kehilangan data yang telah dikonfirmasi |
| 10 | D12 dibanding tujuan dokumen ini sebagai cadangan | D12 melarang Project Lead menulis kode peran lain, D20 hanya berlaku untuk `docs/keputusan-ulang` | Pengambilalihan bagian 9 memakai keputusan baru (U12) dan setiap pengambilalihan dicatat per kartu |
| 11 | Tab UAS Tabel 8 (Q6 S2 sampai S4) dibanding B3 | Q6 resmi tidak memakai S1, padahal B3 butuh v0 dibanding v5 di S1 | Q6 juga dijalankan di S1 untuk B3. Baris S1 diberi skenario `s1` dan tidak dipakai untuk H4 |
| 12 | Rancangan Tabel 5 dibanding skema bersih | Perkiraan ukuran CSV 850 MB dihitung dari 31 kolom, CSV skenario UAS memakai 23 kolom | Perkiraan ditulis sebagai rentang 700 sampai 900 MB dan diganti dengan angka terukur di T2 |
| 13 | Rancangan bagian 7 (semua uji di mesin yang sama) dibanding kerja anggota di komputer masing-masing | Anggota yang menjalankan benchmark di laptopnya sendiri menghasilkan angka yang tidak bisa dibandingkan | Angka kinerja resmi hanya dari komputer Project Lead (U15). Angka dari komputer lain boleh dipakai untuk pengembangan, tidak masuk `results/` di `main` |
| 14 | Transkrip 19 November, Materi 13, dan brief sebelumnya | Durasi 15 sampai 20 menit per kelompok dibanding 10 menit presentasi dan 5 menit tanya jawab, serta brief 15 menit demo dan presentasi | D33 menyiapkan inti 10 menit termasuk video dan tambahan 5 menit terpisah. Jadwal kelas belum ditetapkan. Lihat X01 |
| 15 | Transkrip 19 November dibanding Materi 13 | Dokumentasi 30 November dibanding laporan paling lambat seminggu setelah presentasi | Siapkan paket pada 30 November, revisi diberi versi. Belum dianggap dua pengumpulan berbeda. Lihat X02 |
| 16 | Brief dokumentasi rinci dibanding Materi 13 | Laporan sedetail mungkin dibanding maksimal 10 halaman | D33 menyiapkan laporan utama maksimal 10 halaman termasuk cover dan bukti rinci terpisah, tanpa mengklaim lampiran bebas batas. Lihat X03 |
| 17 | Materi 12 Tugas 4 dibanding D28 | Tugas latihan statistik dan ML dibanding proyek tanpa ML | Pantau tugas terpisah. Tidak ada perubahan lingkup proyek menjadi ML. Lihat X04 |
| 18 | Transkrip 08:57 dibanding 15:01 | Penyebutan Januari di tengah pembahasan Desember | Gunakan 15:01 untuk persiapan rentang 30 November sampai 4 Desember, jangan menetapkan tenggat Januari. Lihat X05 |
