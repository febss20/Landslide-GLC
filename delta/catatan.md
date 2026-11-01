# Catatan Delta Lake (Storage Engineer B), UTS

Catatan ini menjelaskan cara memuat CSV mentah GLC menjadi tabel Delta v0, cara membacanya kembali, dan hasil verifikasinya.
Status dokumen: final untuk UTS (1 November 2026). Perubahan sesudah ini hanya lewat pull request.
Hasil di bawah dijalankan pada 30 Oktober 2026, kecuali uji muat ulang hari 4 yang dijalankan 1 November 2026. Bukti mentahnya ada di `docs/bukti/`.

## 1. Lingkup UTS

UTS hanya membuktikan satu hal untuk Delta Lake: CSV mentah masuk ke tabel Delta dalam **satu commit (v0)**, lalu keluar lagi dengan isi sama persis.
Tidak ada cleaning, tidak ada revisi R1 sampai R5, dan tidak ada angka kinerja resmi. Itu semua pekerjaan UAS.

## 2. Berkas yang terlibat

| Berkas | Fungsi | Ditulis oleh |
|---|---|---|
| `common/spark.py` | `buat_spark()` (SparkSession dengan Delta), `jalur_ada()`, `hapus_jalur()` | Project Lead (D20), dijalankan ulang Storage B |
| `delta/uji_lingkungan.py` | Uji tulis dan baca tabel Delta kecil di HDFS | Project Lead (D20), dijalankan ulang Storage B |
| `delta/muat_raw.py` | CSV di HDFS menjadi tabel Delta v0 | Storage B, diperbaiki Project Lead pada 1 November 2026 (D20): CSV mentah diperiksa sebelum tabel dihapus |
| `delta/baca_keluar.py` | Baca `versionAsOf 0`, tampilkan riwayat, ekspor CSV | Storage B |
| `common/baca_csv.py` | Opsi baca dan tulis CSV yang dipakai semua skrip | Data Collection Engineer |
| `benchmark/cek_roundtrip.py` | Pembanding ekspor terhadap CSV asli | Performance Analyst, dengan perbaikan Project Lead (D20) |

Jalur penting (dari `common/config.py`):
- CSV mentah: `hdfs://namenode:8020/glc/raw/Global_Landslide_Catalog_Export_rows.csv`
- Tabel Delta v0: `hdfs://namenode:8020/glc/delta/glc`
- Ekspor: `exports/delta` (disk lokal, tidak masuk Git)

## 3. Cara menjalankan dari nol

Jalankan dari akar repositori. Di PowerShell, tulis setiap perintah dalam **satu baris**. Tanda `\` untuk pindah baris hanya berlaku di Bash.

```powershell
docker compose up -d --build
python scripts/salin_ke_hdfs.py
docker compose exec -T spark python delta/uji_lingkungan.py
docker compose exec -T spark python delta/muat_raw.py
docker compose exec -T spark python delta/baca_keluar.py
docker compose exec -T spark python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/delta --nama delta
```

Hal yang perlu diketahui:
- HDFS tidak memakai volume (D15). Isi HDFS juga hilang setelah `docker compose stop` lalu `start` (diuji Project Lead, kemungkinan sama setelah Docker atau komputer dimulai ulang), karena NameNode memformat ulang direktorinya setiap dinyalakan dan DataNode lama keluar dengan `Incompatible clusterIDs`. Pemulihannya: `docker compose down`, `docker compose up -d`, jalankan `scripts/salin_ke_hdfs.py` lagi, lalu muat ulang tabel Delta (lihat `docker/README.md`).
- Tabel Delta ada di HDFS masing-masing laptop dan tidak ikut ter-push ke Git.
- Run pertama mengunduh jar Delta dari Maven dan butuh internet. Jar tersimpan di volume `ivy_cache`, jadi run berikutnya cepat.
- Kalau tabel sudah ada, `muat_raw.py` berhenti dengan pesan dan kode keluar 2. Pakai `--muat-ulang` untuk memuat dari awal.
- Kalau CSV mentah tidak ada di HDFS, `muat_raw.py` berhenti dengan kode keluar 1 sebelum menyentuh tabel. Jalankan `python scripts/salin_ke_hdfs.py` dulu.

## 4. Cara kerja

### 4.1 `common/spark.py`: tiga hal inti

1. **Jar Delta lewat `spark.jars.packages`** (`io.delta:delta-spark_2.12:3.2.1`) bersama ekstensi SQL dan katalog Delta. Versi 3.2.x ditujukan untuk Spark 3.5.x.
2. **`spark.hadoop.dfs.replication=1` (D25).** Klien Spark di container tidak membaca `hdfs-site` milik NameNode dan akan meminta replikasi 3. Kontrak menyebut replikasi 1 karena hanya ada satu DataNode. `uji_lingkungan.py` membuktikan semua berkas tabel berreplikasi 1.
3. **`hapus_jalur()` dan `jalur_ada()`** lewat Hadoop FileSystem API dari dalam Spark. Dipakai untuk muat ulang: tabel dihapus lalu ditulis ulang, sehingga log Delta kembali mulai dari v0.

### 4.2 `delta/muat_raw.py`

1. Periksa CSV mentah ada di HDFS, kalau tidak berhenti (kode keluar 1). Pemeriksaan ini harus lebih dulu dari penghapusan: versi sebelum 1 November 2026 menghapus tabel lebih dulu, sehingga CSV yang hilang membuat tabel ikut hilang (dibuktikan di `docs/bukti/muat_ulang_delta_hari4.log` bagian 6). Lalu, kalau tabel sudah ada dan tidak ada `--muat-ulang`, berhenti (kode keluar 2). Dengan `--muat-ulang`, tabel dihapus dulu.
2. Baca CSV lewat `baca_csv_mentah` (multiLine, quote dan escape `"`, UTF-8, `FAILFAST`, semua kolom teks) lalu `tambah_tahun`.
3. Tulis dengan `partitionBy("tahun")` dan `mode("errorifexists")`, sehingga tidak mungkin tanpa sengaja membuat commit kedua.
4. Baca balik `versionAsOf 0` dan jalankan uji cepat: 11.033 record, 31 kolom asli berurutan ditambah `tahun`, 21 nilai tahun, jumlah nilai kosong 31 kolom sama dengan `docs/angka-acuan.md`, 7 record multiline utuh, dan riwayat tepat `[(0, 'WRITE')]`.

Kolom `tahun` diambil dari empat digit tahun di `event_date` (format `MM/DD/YYYY ...`). Nilai yang tidak valid menjadi `tidak_diketahui`. Pada S1 semua valid dan hasilnya 21 nilai tahun. Kolom asli tidak diubah.

Riwayat dibaca lewat SQL (`` DESCRIBE HISTORY delta.`jalur` ``), bukan `from delta.tables import ...`, mengikuti kehati-hatian D11 tentang bentrok nama dengan paket `delta-spark`.

### 4.3 `delta/baca_keluar.py`

Menampilkan `DESCRIBE HISTORY`, membaca `versionAsOf 0`, memastikan 11.033 baris, lalu mengekspor lewat `tulis_csv_ekspor` ke `file:///app/exports/delta`. Fungsi itu hanya memilih 31 kolom asli (tanpa `tahun`), memakai opsi tulis yang pasangannya opsi baca, dan menghasilkan satu berkas `part-*.csv`. Bukti sama-persisnya dihitung oleh `cek_roundtrip.py`, bukan oleh skrip ini.

## 5. Hasil verifikasi

| Pemeriksaan | Hasil | Bukti |
|---|---|---|
| Tulis dan baca tabel Delta kecil di HDFS | Lulus | `docs/bukti/uji_delta_lingkungan.log` (Project Lead) dan `uji_delta_lingkungan_b.log` (Storage B) |
| Semua berkas tabel berreplikasi 1 | Lulus (8 berkas, faktor 1) | `uji_delta_lingkungan_b.log` |
| Unduhan jar Delta dari cache kosong | Berhasil (3 artefak diunduh) | `uji_delta_lingkungan_b.log` |
| `versionAsOf 0` tetap 3 baris setelah commit kedua (tabel kecil) | Lulus | `uji_delta_lingkungan_b.log` |
| Delta v0 berisi 11.033 baris dan 21 file (satu per partisi tahun) | Lulus | `docs/bukti/baca_keluar_delta.log` |
| Riwayat tepat satu commit `WRITE`, versi 0 | Lulus | `baca_keluar_delta.log` dan `muat_delta_v0.log` |
| Uji cepat angka acuan (kolom, nilai kosong, 7 record multiline) | Lulus | `docs/bukti/muat_delta_v0.log` |
| Round-trip: header 31 kolom, 11.033 record, `event_id` sama dan tanpa ganda, SHA-256 per record, 7 record multiline, nilai kosong per kolom | Lulus (pemeriksaan 0 sampai 7) | `baca_keluar_delta.log` dan `docs/bukti/roundtrip_delta.md` |
| Ukuran berkas ekspor | 8.479.717 byte, sama dengan CSV sumber | `baca_keluar_delta.log` |
| Muat ulang dua kali berturut-turut | Tetap v0 dengan 11.033 baris, kedua kali lulus | `docs/bukti/muat_ulang_delta.log` |
| Muat tanpa `--muat-ulang` saat tabel sudah ada | Ditolak dengan kode keluar 2. Berkas log Delta di HDFS tetap satu (`00000000000000000000.json`, 67.304 byte) | `docs/bukti/muat_ulang_delta_hari4.log` bagian 2 |
| Muat ulang saat CSV mentah tidak ada | Berhenti dengan kode keluar 1, tabel tidak disentuh. Versi lama menghapus tabel lalu gagal | `muat_ulang_delta_hari4.log` bagian 3 dan 6 |
| Sesudah tiap muat ulang: riwayat, ekspor, round-trip, hash acuan | Dua kali LULUS. Riwayat tetap satu commit `WRITE` (v0, 21 file, 11.033 baris). Ekspor identik byte antar-muat ulang (SHA-256 sama) | `muat_ulang_delta_hari4.log` bagian 4 dan 5, `docs/bukti/telusur_ekspor.log` bagian 3 |
| Uji asap baca: lookup `event_id` dan top 10 korban jiwa | Jawaban Delta sama dengan Parquet dan Redis, dan sama dengan hitungan langsung dari CSV | `docs/bukti/uji_asap.log` dan `uji_asap_negatif.log` |
| SHA-256 ekspor berbeda dari CSV sumber | Hanya urutan record yang berbeda. Himpunan byte dan baris fisik sama. Bukan selisih isi | `docs/bukti/telusur_ekspor.log` |

Syarat gate yang dipenuhi bagian ini: nomor 3 (Delta v0) dan separuh nomor 7 (muat ulang aman). Separuh lainnya adalah muat ulang Redis (`docs/bukti/muat_ulang_redis.log`).

## 6. Aturan UTS yang dijaga

- Isi sel CSV tidak berubah di titik mana pun. Selisih apa pun akan dicatat di `docs/keputusan.md`, bukan dibereskan dengan cleaning. Pada Delta tidak ada selisih.
- `VACUUM` tidak dijalankan pada tabel Delta, supaya versi lama tetap bisa dibaca.
- Waktu muat dan ukuran disk tidak dicatat sebagai angka resmi. Itu diukur di UAS.

## 7. Keterbatasan dan yang ditunda ke UAS

- Pada tabel GLC baru ada v0. Time travel baru dibuktikan pada tabel uji kecil. Pada tabel GLC, time travel ke versi sebelum perbaikan diuji di UAS setelah ada v1 sampai v5.
- Belum diuji: MERGE untuk R1 sampai R5, perbandingan dengan penulisan ulang partisi Parquet, uji gagal tulis (apakah commit yang terputus tidak terlihat), dan skenario S2 sampai S4.
- Muat ulang tidak atomik: tabel dihapus lalu ditulis. Kalau penulisan terputus sesudah penghapusan, tabel hilang dan harus dimuat dari CSV lagi. Itu aman di UTS karena CSV mentah selalu ada, tetapi belum disimulasikan.
- Delta berjalan di satu DataNode dengan replikasi 1 dan Spark mode lokal. Ini satu mesin, bukan cluster.
- Semua kolom bertipe teks di UTS. Konversi tipe (tanggal, bilangan) adalah bagian cleaning di UAS.

## 8. Bagian Delta Lake untuk laporan UTS

Delta Lake dipilih sebagai tempat riwayat dan perbaikan katalog. Secara fisik ia menyimpan isi tabel sebagai berkas Parquet dan mencatat setiap perubahan di transaction log pada folder `_delta_log`. Karena itu ia termasuk kategori table format atau lakehouse pada Tugas 1: orientasinya kolumnar mengikuti Parquet, sedangkan sifat konsistensinya berasal dari log, yaitu commit yang atomik. Ketersediaannya mengikuti HDFS di bawahnya, yang menurut Tugas 1 termasuk CP.

Pada tahap UTS, kami memuat berkas mentah `Global_Landslide_Catalog_Export_rows.csv` (11.033 record, 31 kolom) ke tabel Delta di HDFS tanpa mengubah isi sel. Pembacaan memakai opsi bersama dari `common/baca_csv.py` yang menangani 7 record dengan baris baru di dalam sel, tanda kutip, dan karakter non-ASCII. Tabel dipartisi per tahun (21 nilai) dan terbentuk dalam tepat satu commit, yaitu versi 0.

Pembuktiannya adalah round-trip: tabel dibaca kembali dengan `versionAsOf 0`, diekspor ke CSV, lalu dibandingkan dengan CSV asli. Jumlah record, himpunan `event_id`, SHA-256 setiap record, 7 record multiline, dan jumlah nilai kosong di 31 kolom semuanya identik. Muat ulang yang dijalankan dua kali berturut-turut juga tetap menghasilkan satu commit dengan 11.033 baris, karena tabel dihapus lalu ditulis dari awal, bukan ditimpa. Pemuat menolak berjalan kalau tabel sudah ada tanpa opsi muat ulang, dan berhenti sebelum menghapus tabel kalau CSV mentah tidak ada di HDFS. Hasil ekspor tidak harus sama byte demi byte dengan CSV asli: SHA-256 berkasnya berbeda karena record dikelompokkan per tahun, sedangkan byte dan baris fisiknya sama. Kesamaan isi dibuktikan per record oleh round-trip dan hash acuan.

Hasil ini baru membuktikan jalur masuk dan keluar yang benar. Kemampuan utama Delta untuk rancangan kami, yaitu perbaikan baris lewat MERGE, pembacaan versi sebelum perbaikan, dan perilaku saat penulisan terputus, diuji pada UAS.
