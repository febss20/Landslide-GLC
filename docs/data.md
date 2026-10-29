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
| **Lokal (Host)** | `data/raw/Global_Landslide_Catalog_Export_rows.csv` | 8.479.717 | `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04` | **IDENTIK** |
| **HDFS Raw** | `hdfs://namenode:8020/glc/raw/Global_Landslide_Catalog_Export_rows.csv` | 8.479.717 | `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04` | **IDENTIK** |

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
28: `created_date`
29. `last_edited_date`
30. `longitude`
31. `latitude`

### Catatan Khusus Karakteristik Data Mentah:
- **Multiline Record (7 baris):** `event_id` = 955, 4713, 7148, 10276, 10799, 10568, 10979 memuat karakter baris baru (`\n`) pada kolom `event_description`. Wajib dibaca dengan opsi `multiLine=true`.
- **Nilai Kosong:** `fatality_count` kosong pada 1.385 baris (menghasilkan 9.648 anggota pada sorted set Redis), `injury_count` kosong pada 5.674 baris, dan `country_name` kosong pada 1.562 baris.
- **Partisi Tahun:** Kolom turunan `tahun` diekstrak menggunakan regex `^\d{2}/\d{2}/(\d{4})` dari `event_date` hanya untuk kebutuhan partisi Delta Lake dan Parquet. Rentang tahun meliputi 21 tahun berbeda (1988 hingga 2017).

---

## 4. Spesifikasi & Hasil Generasi Dataset Sintetis S2 (Skala 10x)

- **Target Skenario:** S2 (10x volume S1) = 110.330 baris.
- **Skrip Generator:** `scripts/data/generate.py --faktor 10 --seed 42`
- **Aturan UTS:** Tetap mempertahankan skema **31 kolom asli** agar selaras dengan kontrak `baca_csv.py` dan `cek_roundtrip.py`.
- **Ketertelusuran ID Sintetis:** `event_id` sintetis dihitung dengan formula `event_id_asli * 100000 + k` ($k = 1 \dots 9$). Penggunaan basis 100.000 menjamin tidak terjadi tabrakan antara `event_id` sintetis dengan `event_id` asli (nilai maksimum ID asli adalah 11.221). Baris asal dapat dilacak deterministik via `event_id // 100000`, dan nomor salinan $k$ diperoleh via `event_id % 100000`.
- **Lokasi & Status Berkas:** `data/generated/glc_s2.csv` (dikecualikan dari pelacakan Git lewat `.gitignore`).
- **Ukuran Berkas:** 85.526.802 byte (~81,56 MB).
- **Checksum SHA-256 S2:** `5aa305570d990565e56fe1db72041e7599996050f8c8f366b1795fff9eeed39e`.

### Hasil Pemeriksaan Invarian Data S2:
| Parameter Invarian | Nilai S1 (Acuan) | Nilai S2 (Aktual 10x) | Target Invarian | Status |
|---|:---:|:---:|:---:|:---:|
| **Total Record** | 11.033 | 110.330 | $11.033 \times 10 = 110.330$ | **LULUS** |
| **Event ID Unik** | 11.033 | 110.330 | 110.330 (0 duplikat) | **LULUS** |
| **Total Korban Jiwa** | 31.061 | 310.610 | $31.061 \times 10 = 310.610$ | **LULUS** |
| **Jumlah Tahun Partisi** | 21 | 21 | 21 tahun unik (1988–2017) | **LULUS** |
| **Jitter Koordinat** | - | $\le \pm 0,5^\circ$ | Pergeseran acak lokasi | **LULUS** |
| **Jitter Tanggal** | - | Dalam tahun sama | Format teks `MM/DD/YYYY` utuh | **LULUS** |

---

## 5. Draf Bagian Dataset untuk Laporan UTS Kelompok

*(Bagian ini disiapkan oleh Data Collection Engineer untuk disalin ke bab Dataset pada laporan progres UTS kelompok)*

### Deskripsi Dataset & Sumber
Studi kasus ini menggunakan dataset **NASA Global Landslide Catalog (GLC)** yang dihimpun oleh NASA Goddard Space Flight Center (GSFC) dari laporan media daring, artikel ilmiah, dan basis data bencana global sekunder. Berkas ekspor katalog (`Global_Landslide_Catalog_Export_rows.csv`) diunduh secara resmi pada 28 Oktober 2026 dari portal [data.nasa.gov](https://data.nasa.gov/dataset/global-landslide-catalog-export). Dataset berukuran 8.479.717 byte dan memuat 11.033 record kejadian tanah longsor global dalam kurun waktu 1988 hingga 2017 (terbagi ke dalam 21 tahun partisi).

### Karakteristik Struktur & Tantangan Teknis Data Mentah
Berdasarkan hasil profiling menyeluruh pada tahap UTS (Hari 1), dataset memiliki karakteristik khusus yang menuntut konfigurasi I/O ketat:
1. **Preservasi Nilai Mentah Tanpa Cleaning:** Sesuai batasan UTS kelompok, seluruh 31 atribut asli disimpan sebagai tipe data teks (`StringType`). Tidak dilakukan imputasi *missing value*, perataan spasi, maupun transformasi tipe angka/tanggal agar pembuktian *cell-by-cell roundtrip* bersifat murni.
2. **Karakter Newline di Dalam Kolom (Multiline):** Terdapat 7 record yang memuat karakter baris baru (`\n`) pada teks deskripsi (`event_id`: 955, 4713, 7148, 10276, 10799, 10568, 10979), sehingga menyebabkan jumlah baris fisik berkas mencapai 11.060 baris. Seluruh proses pembacaan Spark dikonfigurasi wajib dengan opsi `multiLine=true`.
3. **Karakter Non-ASCII & Karakter Khusus:** Sebanyak 3.509 baris memuat karakter non-ASCII, 829 baris bertanda kutip ganda, dan 10.093 baris bertanda koma di dalam sel teks. Seluruh skrip pembacaan dan ekspor dikunci pada encoding `UTF-8` dengan *quote/escape* karakter ganda (`"`).
4. **Pola Nilai Kosong (*Null/Empty*):** Atribut `fatality_count` kosong pada 1.385 baris (sehingga menghasilkan tepat 9.648 anggota pada *sorted set* Redis `glc:v0:z:fatality`), `country_name` kosong pada 1.562 baris, dan `event_time` kosong 100%.

### Verifikasi Penyimpanan HDFS & Dataset Skala 10x (S2)
Dataset mentah berhasil disalin ke zona raw HDFS (`/glc/raw/`) dengan checksum SHA-256 `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04` yang terbukti 100% identik dengan sumber lokal. Selain itu, generator volume sintetis S2 (skala 10x = 110.330 baris) telah berhasil dibangun dengan *fixed seed* 42 dan formula ID deterministik berbasis 100.000, menghasilkan data yang memenuhi seluruh invarian statistik (total korban tepat 10x lipat = 310.610 jiwa, 0 duplikasi ID, dan sebaran 21 partisi tahun tetap terjaga).

---

## 6. Pembekuan Data & Pemenuhan Gate UTS

Data resmi dibekukan (*frozen*) untuk seluruh peran pada tahap UTS dengan rincian status gerbang kelulusan:

| Syarat Gate | Deskripsi Syarat | Berkas Bukti | Status |
|:---:|---|---|:---:|
| **Gate 2** | Profil data sesuai Rancangan: 11.033 record, 31 kolom, 7 record multiline | [`docs/profil-data.md`](profil-data.md) | **LULUS** |
| **Gate 6 (Kesiapan)** | Tersedia berkas acuan hash per baris untuk memvalidasi uji roundtrip ekspor storage | [`data/acuan/hash_baris_s1.csv`](../data/acuan/hash_baris_s1.csv) | **SIAP UJI** |
| **Gate 8** | Checksum SHA-256 berkas lokal, HDFS, dan seed generator S2 tercatat resmi | `docs/data.md`, `docs/keputusan.md` | **LULUS** |

