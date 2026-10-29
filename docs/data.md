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

## 4. Rencana Dataset Sintetis S2 (Skala 10x)

- **Target Skenario:** S2 (10x volume S1) = 110.330 baris.
- **Aturan UTS:** Tetap mempertahankan skema 31 kolom asli agar selaras dengan kontrak `baca_csv.py` dan `cek_roundtrip.py`.
- **Ketertelusuran:** `event_id` sintetis dihitung dengan `event_id_asli * 1000 + k` ($k = 1 \dots 9$), sehingga baris asal dapat dilacak secara deterministik (`event_id // 1000`).
- **Lokasi Keluaran:** Disimpan lokal di `data/generated/` (dikecualikan oleh `.gitignore`).
