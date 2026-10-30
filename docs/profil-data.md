# Laporan Profil Data Mentah NASA GLC

Dokumen ini dibangkitkan secara otomatis oleh skrip `scripts/profil_csv.py` untuk membuktikan keselarasan dataset mentah `data/raw/Global_Landslide_Catalog_Export_rows.csv` terhadap `docs/angka-acuan.md` dan Rancangan Tugas 2.

## 1. Identitas & Karakteristik Berkas Mentah

| Parameter | Nilai Aktual | Nilai Acuan | Status |
|---|---|---|:---:|
| Ukuran byte | `8479717` | `8479717` | **SESUAI** |
| SHA-256 | `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04` | `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04` | **SESUAI** |
| BOM di awal | `False` | `False` | **SESUAI** |
| Karakter CR | `False` | `False` | **SESUAI** |
| Baris fisik | `11060` | `11060` | **SESUAI** |

## 2. Struktur Data & Konsistensi Kolom

| Parameter | Nilai Aktual | Nilai Acuan | Status |
|---|---|---|:---:|
| Total record | `11033` | `11033` | **SESUAI** |
| Jumlah kolom header | `31` | `31` | **SESUAI** |
| Header identik KOLOM_ASLI | `True` | `True` | **SESUAI** |
| Record kolom salah | `0` | `0` | **SESUAI** |
| Event ID unik | `11033` | `11033` | **SESUAI** |
| Event ID ganda | `0` | `0` | **SESUAI** |
| Jumlah record multiline | `7` | `7` | **SESUAI** |
| Record bertanda kutip | `829` | `829` | **SESUAI** |
| Record bertanda koma | `10093` | `10093` | **SESUAI** |
| Record non-ASCII | `3509` | `3509` | **SESUAI** |
| Tanggal tidak cocok MM/DD/YYYY | `0` | `0` | **SESUAI** |
| Rentang tahun | `(1988, 2017)` | `(1988, 2017)` | **SESUAI** |
| Jumlah tahun partisi | `21` | `21` | **SESUAI** |
| Anggota sorted set korban | `9648` | `9648` | **SESUAI** |

## 3. Daftar 7 Record Multiline

Record berikut memiliki karakter baris baru (*newline*) di dalam salah satu kolomnya sehingga pembacaan CSV wajib menggunakan opsi `multiLine=True`:

| Nomor | event_id | Kolom Terdampak | Status Terhadap Acuan |
|:---:|---|---|:---:|
| 1 | `955` | `event_description` | **SESUAI** |
| 2 | `4713` | `event_description` | **SESUAI** |
| 3 | `7148` | `event_description` | **SESUAI** |
| 4 | `10276` | `event_description` | **SESUAI** |
| 5 | `10799` | `event_description` | **SESUAI** |
| 6 | `10568` | `event_description` | **SESUAI** |
| 7 | `10979` | `event_description` | **SESUAI** |

## 4. Nilai Kosong per Kolom (31 Kolom Asli)

| No | Nama Kolom | Jumlah Kosong (Aktual) | Jumlah Kosong (Acuan) | Status |
|:---:|---|:---:|:---:|:---:|
| 1 | `source_name` | 0 | 0 | **SESUAI** |
| 2 | `source_link` | 846 | 846 | **SESUAI** |
| 3 | `event_id` | 0 | 0 | **SESUAI** |
| 4 | `event_date` | 0 | 0 | **SESUAI** |
| 5 | `event_time` | 11,033 | 11,033 | **SESUAI** |
| 6 | `event_title` | 0 | 0 | **SESUAI** |
| 7 | `event_description` | 862 | 862 | **SESUAI** |
| 8 | `location_description` | 102 | 102 | **SESUAI** |
| 9 | `location_accuracy` | 2 | 2 | **SESUAI** |
| 10 | `landslide_category` | 1 | 1 | **SESUAI** |
| 11 | `landslide_trigger` | 23 | 23 | **SESUAI** |
| 12 | `landslide_size` | 9 | 9 | **SESUAI** |
| 13 | `landslide_setting` | 69 | 69 | **SESUAI** |
| 14 | `fatality_count` | 1,385 | 1,385 | **SESUAI** |
| 15 | `injury_count` | 5,674 | 5,674 | **SESUAI** |
| 16 | `storm_name` | 10,456 | 10,456 | **SESUAI** |
| 17 | `photo_link` | 9,537 | 9,537 | **SESUAI** |
| 18 | `notes` | 10,716 | 10,716 | **SESUAI** |
| 19 | `event_import_source` | 1,563 | 1,563 | **SESUAI** |
| 20 | `event_import_id` | 1,562 | 1,562 | **SESUAI** |
| 21 | `country_name` | 1,562 | 1,562 | **SESUAI** |
| 22 | `country_code` | 1,562 | 1,562 | **SESUAI** |
| 23 | `admin_division_name` | 1,637 | 1,637 | **SESUAI** |
| 24 | `admin_division_population` | 1,562 | 1,562 | **SESUAI** |
| 25 | `gazeteer_closest_point` | 1,563 | 1,563 | **SESUAI** |
| 26 | `gazeteer_distance` | 1,562 | 1,562 | **SESUAI** |
| 27 | `submitted_date` | 10 | 10 | **SESUAI** |
| 28 | `created_date` | 1 | 1 | **SESUAI** |
| 29 | `last_edited_date` | 0 | 0 | **SESUAI** |
| 30 | `longitude` | 0 | 0 | **SESUAI** |
| 31 | `latitude` | 0 | 0 | **SESUAI** |

## 5. Sebaran Nilai Kunci & Verifikasi Rancangan

### A. Sebaran `event_import_source`

| Nilai | Jumlah Aktual | Jumlah Acuan | Status |
|---|:---:|:---:|:---:|
| `glc` | 9,379 | 9,379 | **SESUAI** |
| *(kosong)* | 1,563 | 1,563 | **SESUAI** |
| `test` | 90 | 90 | **SESUAI** |
| `Included as a subset of an article, more information may be found somewhere else` *(catatan: di docs/angka-acuan.md tertulis titik alih-alih koma)* | 1 | 1 | **SESUAI** |

### B. Cakupan Wilayah & Negara
- Total negara unik: **141** (Sesuai Rancangan Tabel 3: 141 negara)
- Baris dengan negara kosong: **1,562** (14,2%)
- 5 Negara terbanyak kejadian:
  1. United States: 2,992 kejadian
  2. India: 1,265 kejadian
  3. Philippines: 675 kejadian
  4. Nepal: 481 kejadian
  5. China: 426 kejadian
- Kejadian di Indonesia: **355** kejadian

### C. Kategori Longsor (`landslide_category`)
- Total kategori berbeda: **15**
  - `landslide`: 7,648
  - `mudslide`: 2,100
  - `rock_fall`: 671
  - `complex`: 232
  - `debris_flow`: 194

### D. Pemicu Longsor (`landslide_trigger`)
- Total pemicu berbeda: **19**
  - `downpour`: 4,680
  - `rain`: 2,592
  - `unknown`: 1,691
  - `continuous_rain`: 748
  - `tropical_cyclone`: 561

### E. Statistik Korban Jiwa (`fatality_count`)
- Record terisi: **9,648** baris
- Record kosong: **1,385** baris
- Total korban terhitung: **31,061** jiwa (Sesuai Rancangan Tabel 4: 31.061)
- Nilai korban terbesar: **5,000** jiwa (Sesuai Rancangan Tabel 4: 5.000)
- Anggota sorted set Redis (`glc:v0:z:fatality`): **9,648** anggota

### F. Karakteristik Deskripsi & Tanggal
- `event_description` terisi: **10,171** baris (Rata-rata: 393.1 karakter, Terpanjang: 1,003 karakter)
- `created_date` variasi nilai unik: **420** nilai
- `last_edited_date` variasi nilai unik: **1** nilai (`02/15/2018 03:51:00 PM`)

## 6. Kesimpulan

> [!IMPORTANT]
> Seluruh 11.033 record, 31 kolom asli, 11.060 baris fisik, 7 record multiline, dan sebaran nilai kosong telah terbukti **100% SESUAI** dengan acuan `docs/angka-acuan.md` dan Rancangan Tugas 2. Status gate diputuskan Project Lead di `docs/gate-uts.md`.
