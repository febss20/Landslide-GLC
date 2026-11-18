# Dokumentasi Dataset NASA Global Landslide Catalog (GLC)

Dokumen ini mencatat identitas sumber, integritas checksum, struktur, dan lokasi penyimpanan dataset mentah yang digunakan pada pengujian Tugas 2 Big Data (Kelompok 5, Kelas D).

## 1. Identitas & Sumber Data

| Parameter | Keterangan |
|---|---|
| **Nama Dataset** | NASA Global Landslide Catalog (GLC) Export |
| **Penyusun** | NASA Goddard Space Flight Center |
| **Sumber Daring** | [data.nasa.gov - Global Landslide Catalog Export](https://data.nasa.gov/dataset/global-landslide-catalog-export) |
| **Tanggal Unduh** | 28 Oktober 2026 |
| **Nama Berkas** | `Global_Landslide_Catalog_Export_rows.csv` |
| **Format** | CSV (Tabular, pemisah koma `,`, kutip ganda `"`, encoding UTF-8) |
| **Sitasi Wajib** | 1. Kirschbaum, D. B., dkk. (2010). *A global landslide catalog for hazard applications*. Natural Hazards, 52(3), 561-575.<br>2. Kirschbaum, D., dkk. (2015). *Spatial and temporal analysis of a global landslide catalog*. Geomorphology, 249, 4-15. |

---

## 2. Karakteristik & Verifikasi Checksum

Integritas berkas mentah diverifikasi secara kriptografis menggunakan algoritma SHA-256 baik pada penyimpanan lokal maupun setelah disalin ke sistem berkas terdistribusi HDFS:

| Lokasi Penyimpanan | Jalur Berkas | Ukuran (Byte) | Checksum SHA-256 | Status |
|---|---|:---:|---|:---:|
| **Lokal (Host)** | `data/raw/Global_Landslide_Catalog_Export_rows.csv` | 8.479.717 | `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04` | **TERVERIFIKASI** (dihitung ulang Project Lead, 29 Oktober 2026) |
| **HDFS Raw** | `hdfs://namenode:8020/glc/raw/Global_Landslide_Catalog_Export_rows.csv` | 8.479.717 | `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04` | **IDENTIK** ([log](bukti/salin_ke_hdfs.log), 29 Oktober 2026) |

Karakteristik fisik berkas:
- **Baris fisik (termasuk header):** 11.060 baris.
- **Jumlah record data:** 11.033 record.
- **BOM (Byte Order Mark):** Tidak ada (`False`).
- **Karakter Carriage Return (`\r`):** Tidak ada (`False`). Akhir baris menggunakan Line Feed (`\n`).

---

## 3. Struktur Kolom & Skema Pembacaan

Seluruh 31 kolom asli dimuat apa adanya tanpa perubahan tipe data (seluruhnya bertipe `StringType`) sesuai kontrak teknis UTS:

1. `source_name`
2. `source_link`
3. `event_id`
4. `event_date`
5. `event_time`
6. `event_title`
7. `event_description`
8. `location_description`
9. `location_accuracy`
10. `landslide_category`
11. `landslide_trigger`
12. `landslide_size`
13. `landslide_setting`
14. `fatality_count`
15. `injury_count`
16. `storm_name`
17. `photo_link`
18. `notes`
19. `event_import_source`
20. `event_import_id`
21. `country_name`
22. `country_code`
23. `admin_division_name`
24. `admin_division_population`
25. `gazeteer_closest_point`
26. `gazeteer_distance`
27. `submitted_date`
28. `created_date`
29. `last_edited_date`
30. `longitude`
31. `latitude`

### Catatan Khusus Karakteristik Data Mentah:
- **Multiline Record (7 baris):** `event_id` = 955, 4713, 7148, 10276, 10799, 10568, 10979 memuat karakter baris baru (`\n`) pada kolom `event_description`. Wajib dibaca dengan opsi `multiLine=true`.
- **Nilai Kosong:** `fatality_count` kosong pada 1.385 baris (menghasilkan 9.648 anggota pada sorted set Redis), `injury_count` kosong pada 5.674 baris, dan `country_name` kosong pada 1.562 baris.
- **Partisi Tahun:** Kolom turunan `tahun` diekstrak menggunakan regex `^\d{2}/\d{2}/(\d{4})` dari `event_date` hanya untuk kebutuhan partisi Delta Lake dan Parquet. Rentang tahun meliputi 21 tahun berbeda (1988 hingga 2017).

---

## 4. Prototipe UAS: Generator Dataset Sintetis S2 (10x)

S2 tidak dikerjakan dan tidak dimuat pada tahap UTS (keputusan D16). Skrip di bawah disimpan sebagai prototipe untuk UAS dan sudah disesuaikan dengan kontrak terbaru (D18).

- **Skrip:** `scripts/data/generate.py --faktor 10 --seed 42`
- **Rumus id:** `event_id` salinan = `event_id asli + k x 1.000.000` dengan k = 1 sampai 9 (k = 0 adalah baris asli). Baris asal dibaca dengan `event_id % 1.000.000` dan nomor salinan dengan `event_id // 1.000.000`. Tidak ada tabrakan dengan id asli (maksimum 11.221) sampai k = 99.
- **Isi salinan:** hanya `event_id`, `event_date`, `longitude`, dan `latitude` yang berbeda dari baris asal. Koordinat digeser acak paling jauh 0,5 derajat dan tetap dalam rentang valid (longitude dibungkus, latitude dipotong). Tanggal digeser di dalam tahun yang sama.
- **Skema:** tetap 31 kolom. Kolom `is_synthetic` dan `source_event_id` serta skema 33 kolom di `baca_csv.py` dikerjakan di UAS.
- **Akhir baris:** LF, sama dengan S1.
- **Lokasi dan status berkas:** `data/generated/glc_s2.csv`, dikecualikan dari Git lewat `.gitignore`.
- **Ukuran berkas:** 85.216.757 byte (~81,27 MB).
- **Checksum SHA-256:** `fb0f1c586ef4bc272a6abbc58352b4ac98fda4723c950fdd8c877289fdb702a0` (seed 42, dijalankan dua kali dengan hasil sama).

| Parameter Invarian | S1 (Acuan) | S2 (Aktual) | Target | Status |
|---|:---:|:---:|:---:|:---:|
| Total record | 11.033 | 110.330 | 110.330 | LULUS |
| Event ID unik | 11.033 | 110.330 | 110.330 (0 duplikat) | LULUS |
| Total korban jiwa | 31.061 | 310.610 | 310.610 | LULUS |
| Jumlah tahun partisi | 21 | 21 | 21 (1988 sampai 2017) | LULUS |
| 11.033 baris pertama | S1 | Identik dengan S1 | Identik | LULUS |
| Koordinat salinan | | Dalam batas valid | Longitude -180 sampai 180, latitude -90 sampai 90 | LULUS |

---

## 5. Bagian Dataset untuk Laporan UTS Kelompok

*(Bagian ini disiapkan untuk disalin ke bab Dataset pada laporan progres UTS kelompok. Final untuk UTS pada 1 November 2026. Disusun ulang Project Lead karena Data Collection Engineer belum melapor (D20), pemilik perlu meninjau)*

### Deskripsi Dataset & Sumber
Studi kasus ini menggunakan dataset **NASA Global Landslide Catalog (GLC)** yang dihimpun oleh NASA Goddard Space Flight Center (GSFC) dari laporan media daring, artikel ilmiah, dan basis data bencana global sekunder. Berkas ekspor katalog (`Global_Landslide_Catalog_Export_rows.csv`) diunduh secara resmi pada 28 Oktober 2026 dari portal [data.nasa.gov](https://data.nasa.gov/dataset/global-landslide-catalog-export). Dataset berukuran 8.479.717 byte dan memuat 11.033 record kejadian tanah longsor global dalam kurun waktu 1988 hingga 2017 (terbagi ke dalam 21 tahun partisi).

### Karakteristik Struktur & Tantangan Teknis Data Mentah
Berdasarkan hasil profiling menyeluruh pada tahap UTS (Hari 1), dataset memiliki karakteristik khusus yang menuntut konfigurasi I/O ketat:
1. **Preservasi Nilai Mentah Tanpa Cleaning:** Sesuai batasan UTS kelompok, seluruh 31 atribut asli disimpan sebagai tipe data teks (`StringType`). Tidak dilakukan imputasi *missing value*, perataan spasi, maupun transformasi tipe angka/tanggal agar pembuktian *cell-by-cell roundtrip* bersifat murni.
2. **Karakter Newline di Dalam Kolom (Multiline):** Terdapat 7 record yang memuat karakter baris baru (`\n`) pada teks deskripsi (`event_id`: 955, 4713, 7148, 10276, 10799, 10568, 10979), sehingga menyebabkan jumlah baris fisik berkas mencapai 11.060 baris. Seluruh proses pembacaan Spark dikonfigurasi wajib dengan opsi `multiLine=true`.
3. **Karakter Non-ASCII & Karakter Khusus:** Sebanyak 3.509 baris memuat karakter non-ASCII, 829 baris bertanda kutip ganda, dan 10.093 baris bertanda koma di dalam sel teks. Seluruh skrip pembacaan dan ekspor dikunci pada encoding `UTF-8` dengan *quote/escape* karakter ganda (`"`).
4. **Pola Nilai Kosong (*Null/Empty*):** Atribut `fatality_count` kosong pada 1.385 baris (sehingga menghasilkan tepat 9.648 anggota pada *sorted set* Redis `glc:v0:z:fatality`), `country_name` kosong pada 1.562 baris, dan `event_time` kosong 100%.

### Verifikasi Penyimpanan HDFS
Dataset mentah disalin ke zona raw HDFS (`/glc/raw/`) dengan `scripts/salin_ke_hdfs.py`, yang membandingkan SHA-256 berkas di HDFS dengan checksum sumber `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04`. Hasilnya identik dan tercatat di `docs/bukti/salin_ke_hdfs.log`. Uji pembacaan Spark dari HDFS (`scripts/uji_baca_csv.py`) lulus: 11.033 baris, 31 kolom, 21 nilai tahun, dan 7 record multiline utuh (`docs/bukti/uji_baca_csv.log`).

### Pembuktian Data Masuk dan Keluar

Data yang sama dimuat tanpa perubahan ke Delta Lake, Parquet, dan Redis, lalu dibaca kembali dan diekspor ke CSV. Ketiga ekspor lulus pembanding round-trip (header 31 kolom asli, 11.033 record, himpunan `event_id`, SHA-256 setiap record, 7 record multiline, dan jumlah nilai kosong di 31 kolom) dan cocok dengan berkas hash acuan untuk semua 11.033 record.
Berkas ekspor tidak sama byte demi byte dengan CSV asli karena urutan record berbeda: Delta dan Parquet mengelompokkan record per tahun, Redis mengurutkan menurut `event_id`. Himpunan byte dan baris fisiknya sama, sehingga tanda kutip, koma, dan akhir baris tidak berubah. Rincian ada di bagian 6 dan `docs/bukti/telusur_ekspor.log`.

---

## 6. Hash Acuan, Hasil Ekspor, dan Penelusuran Selisih

### Berkas hash acuan

`data/acuan/hash_baris_s1.csv` berisi satu baris per record (11.033 baris, kolom `event_id` dan `sha256`, SHA-256 berkas acuan `31d8ac9fe3ec0a1c90bb44c29a9d89b74b437c6878c896221c84d44237569974`).
Hash satu record adalah SHA-256 dari UTF-8 teks 31 nilai kolom asli (urut `KOLOM_ASLI`) yang digabung dengan pemisah `\x1f`. Nilai kosong ikut sebagai string kosong. Pemisah itu tidak muncul di data, jadi dua record berbeda tidak bisa menghasilkan teks gabungan yang sama.
Mode `periksa` pada `scripts/hash_acuan.py` membandingkan ekspor dengan berkas ini dan GAGAL bila header bukan tepat 31 kolom asli, ada baris kosong, jumlah kolom salah, `event_id` ganda, record hilang atau ekstra, atau ada hash yang berbeda. Urutan kolom dan urutan record boleh berbeda.

### Hasil pemeriksaan ketiga ekspor

| Pemeriksaan | Delta | Parquet | Redis | Bukti |
|---|---|---|---|---|
| Hash acuan cocok | 11.033 dari 11.033 | 11.033 dari 11.033 | 11.033 dari 11.033 | `docs/bukti/periksa_hash_acuan.log` |
| Record multiline utuh (955, 4713, 7148, 10276, 10568, 10799, 10979) | 7 dari 7 | 7 dari 7 | 7 dari 7 | `periksa_hash_acuan.log` |
| Jumlah nilai kosong per kolom sama dengan CSV asli (pemeriksaan 7) | Sama | Sama | Sama | `docs/bukti/roundtrip_delta.md`, `roundtrip_parquet.md`, `roundtrip_redis.md` |
| Ekspor lawan CSV sumber pada tingkat byte | Hanya urutan record | Hanya urutan record | Hanya urutan record | `docs/bukti/telusur_ekspor.log` |

Nilai kosong pada data mentah (acuan di `docs/angka-acuan.md`): `event_time` kosong di semua 11.033 record, `fatality_count` 1.385, `injury_count` 5.674, `country_name` 1.562, `notes` 10.716, `storm_name` 10.456, dan `photo_link` 9.537. Angka tiap kolom identik di ketiga ekspor.

### Mengapa SHA-256 ekspor berbeda dari CSV sumber

Ukuran ekspor sama persis dengan CSV sumber (8.479.717 byte), tetapi SHA-256-nya berbeda. Penelusuran dengan `scripts/telusur_ekspor.py` menunjukkan penyebab tunggal: urutan record.
Himpunan byte dan himpunan baris fisik sama dengan CSV sumber, sehingga tanda kutip, koma, akhir baris, dan isi sel tidak berubah.
Delta dan Parquet dipartisi per tahun, jadi hasil ekspornya mengelompokkan record per tahun (21 kelompok). Redis tidak punya urutan bawaan, jadi `redis/ekspor.py` mengurutkan menurut `event_id`.
Karena itu bukti sama isi tidak memakai SHA-256 berkas. Buktinya `benchmark/cek_roundtrip.py` dan `scripts/hash_acuan.py periksa`, yang membandingkan record satu per satu dan tidak peduli urutan.

## 7. Status Gate UTS

Status gate ditetapkan Project Lead berdasarkan bukti. Tabel ini hanya mencatat berkas bukti dari Data Collection Engineer.

| Gate | Deskripsi | Berkas Bukti | Status |
|:---:|---|---|:---:|
| **Gate 2** | Profil data sesuai Rancangan: 11.033 record, 31 kolom, 7 record multiline | [`docs/profil-data.md`](profil-data.md) | Angka dihitung ulang Project Lead dan cocok. Penetapan di `gate-uts.md` |
| **Pendukung Gate 6** | Berkas acuan hash per baris untuk memeriksa ekspor storage | [`data/acuan/hash_baris_s1.csv`](../data/acuan/hash_baris_s1.csv) | Siap dipakai. 11.033 hash sama dengan hitung ulang independen. Sudah dipakai memeriksa ekspor Delta, Parquet, dan Redis, semuanya cocok (bagian 6) |
| **Gate 8** | Checksum CSV dan versi perangkat lunak tercatat | `docs/data.md`, `docs/keputusan.md` | Checksum lokal dan HDFS tercatat. Semua versi tercetak di `bukti/versi.log` dan tercatat di `versi.md`. Uji tulis dan baca delta-spark lulus (`bukti/uji_delta_lingkungan.log`) dan uji Redis lulus (`bukti/smoke_redis.log`) |

## 8. Pembekuan Data (hari 5)

Data masukan UTS dibekukan pada 1 November 2026. Perubahan satu byte pada CSV berarti checksum dan seluruh bukti harus diulang.

| Hal | Nilai beku | Cara memeriksa dan bukti |
|---|---|---|
| Berkas | `data/raw/Global_Landslide_Catalog_Export_rows.csv`, 8.479.717 byte | `docs/bukti/verifikasi_gate_uts.log` bagian gate 2 dan 8 |
| SHA-256 | `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04`. Salinan lokal dan salinan di HDFS identik | Dihitung ulang 1 November 2026 (`sha256sum` dan `hdfs dfs -cat \| sha256sum`), sama dengan `docs/keputusan.md` |
| Struktur | 11.033 record, 31 kolom, 11.060 baris fisik, `event_id` unik, 21 tahun (1988 sampai 2017) | `python scripts/profil_csv.py`: 55 dari 55 pemeriksaan SESUAI. Laporan resmi `docs/profil-data.md` |
| Record multiline | 7: `event_id` 955, 4713, 7148, 10276, 10568, 10799, 10979 | `docs/profil-data.md`, `docs/bukti/periksa_hash_acuan.log` (7 dari 7 utuh di tiga ekspor) |
| Hash acuan | `data/acuan/hash_baris_s1.csv`, 11.033 baris, SHA-256 berkas `31d8ac9fe3ec0a1c90bb44c29a9d89b74b437c6878c896221c84d44237569974` | `python scripts/hash_acuan.py periksa` pada tiga ekspor: 11.033 cocok |
| Nilai kosong | 31 kolom, angka di `docs/angka-acuan.md` (misalnya `event_time` 11.033, `fatality_count` 1.385) | Pemeriksaan 7 pada `docs/bukti/roundtrip_*.md` |
| Ruang lingkup | Hanya S1. Skenario S2 sampai S4 tidak dimuat di UTS (D16) | Bagian 4 berisi prototipe untuk UAS |

---

## 9. Dataset Bersih dan Skenario Volume UAS (S1–S4)

Pada tahap UAS (Kartu T1 dan T2, mengacu ke keputusan `D28` dan `D30`), dataset dibersihkan menjadi skema **23 kolom (`KOLOM_BERSIH`)** dengan zona waktu sesi Spark `UTC` lewat `scripts/bersihkan.py`, lalu digandakan menjadi skenario **S2–S4** memakai `scripts/data/generate.py` dengan `--seed 42` dan rumus salinan `event_id = event_id_asli + k x 1.000.000` ($k = 1 \dots f - 1$). Seluruh berkas skenario lokal berada di `data/generated/` (dikecualikan dari Git via `.gitignore`).

| Skenario | Faktor | Total Baris | Baris Asli / Sintetis | Ukuran Berkas | SHA-256 (Lokal & HDFS) | Jalur HDFS (`dfs.replication=1`) | Log Bukti |
|:---:|:---:|---:|---:|---:|---|---|---|
| **S1** (`s1.csv`) | 1x | 11.033 | 11.033 / 0 | 6.060.311 byte (5,78 MB) | `a309b5a89e01c4a942cd32177db49052212d4e86e3c12cb6ab5eb286efba6bab` | `/glc/uas/s1/csv/data.csv` | `docs/bukti/uas/T1_s1.log`, `docs/bukti/uas/T3a.log` |
| **S2** (`s2.csv`) | 10x | 110.330 | 11.033 / 99.297 | 60.928.456 byte (58,11 MB) | `e3cf0f5bc5e6c72a994d29b53002c3d65e3eacdfda7547eff2f12604a148b798` | `/glc/uas/s2/csv/data.csv` | `docs/bukti/uas/T2_s2.log`, `docs/bukti/uas/T3a.log` |
| **S3** (`s3.csv`) | 50x | 551.650 | 11.033 / 540.617 | 305.227.354 byte (291,09 MB) | `00b7fb5e97216d77b25a92fcd678db2f09931ef0d530a57946b6064f7687129a` | `/glc/uas/s3/csv/data.csv` | `docs/bukti/uas/T2_s3.log`, `docs/bukti/uas/T3a.log` |
| **S4** (`s4.csv`) | 100x | 1.103.300 | 11.033 / 1.092.267 | 610.600.567 byte (582,31 MB) | `0820229bc2adaabe7c45c7ceb64b4b21e85009aa7d55fa6406685db44b4dccfc` | `/glc/uas/s4/csv/data.csv` | `docs/bukti/uas/T2_s4.log`, `docs/bukti/uas/T3a.log` |

### Ringkasan Pemeriksaan Invarian & Salinan HDFS UAS (`C10`, `C11`, `C12`, `C13`)

- **Identitas awalan S1:** `11.033` baris pertama pada `s2.csv`, `s3.csv`, dan `s4.csv` terbukti 100% identik byte dengan `s1.csv` (`is_synthetic=false`, `source_event_id=event_id`), termasuk `7` record multiline dan seluruh nilai kosong (`null` ditulis sebagai sel kosong).
- **Invarian volume & korban jiwa:** Total `fatality_count` terisi dan jumlahnya tepat kelipatan faktor skenario: S1 `31.061` (`9.648` terisi), S2 `310.610` (`96.480` terisi), S3 `1.553.050` (`482.400` terisi), dan S4 `3.106.100` (`964.800` terisi).
- **Invarian distribusi & batas salinan:** Sebaran per `tahun` (`21` nilai), `country_code`, dan `landslide_category` tepat $f$ kali S1; tanggal salinan tetap pada tahun dan jam asal dengan `bulan` diperbarui; koordinat salinan bergeser $\le 0,5^\circ$ dengan `latitude` pada `[-90, 90]` dan `longitude` pada `[-180, 180]`.
- **Determinisme:** Pengulangan pembangkitan S2 dengan `--seed 42` menghasilkan SHA-256 identik (`e3cf0f5bc5e6c72a994d29b53002c3d65e3eacdfda7547eff2f12604a148b798`).
- **Penyalinan HDFS (`C13` & `D25`):** Keempat berkas skenario (`s1.csv`–`s4.csv`) disalin ke `/glc/uas/s{1..4}/csv/data.csv` via `scripts/salin_skenario_ke_hdfs.py --skenario semua` dengan `dfs.replication=1`, ukuran byte dan SHA-256 HDFS identik dengan berkas lokal (`docs/bukti/uas/T3a.log`).

