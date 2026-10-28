# Angka acuan CSV mentah

Diperiksa Project Lead pada 2026-10-28 dengan skrip pemeriksaan sementara yang tidak disimpan di repositori ini. Data Collection Engineer wajib mereproduksi semua angka ini lewat `scripts/profil_csv.py` di hari 1 dan melapor bila ada yang berbeda.

## Berkas

- Nama: `Global_Landslide_Catalog_Export_rows.csv`
- Ukuran: 8.479.717 byte
- SHA-256: `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04`
- BOM di awal berkas: tidak
- Karakter CR di dalam berkas: tidak

## Struktur

| Pengukuran | Nilai | Catatan |
|---|---|---|
| Baris fisik (termasuk header) | 11.060 | |
| Record | 11.033 | sesuai |
| Kolom pada header | 31 | header sama dengan KOLOM_ASLI: ya |
| Record dengan jumlah kolom salah | 0 | |
| event_id unik | 11.033 | ganda: 0 |
| Record dengan baris baru di dalam sel | 7 | event_id: 955, 4713, 7148, 10276, 10799, 10568, 10979 |
| Record dengan tanda kutip di dalam sel | 829 | |
| Record dengan koma di dalam sel | 10.093 | |
| Record dengan karakter non-ASCII | 3.509 | |
| event_date tidak cocok pola MM/DD/YYYY | 0 | |
| Rentang tahun pada event_date | 1988 sampai 2017 | 21 tahun berbeda (jumlah partisi) |

## Nilai kosong per kolom

| Kolom | Kosong |
|---|---|
| source_name | 0 |
| source_link | 846 |
| event_id | 0 |
| event_date | 0 |
| event_time | 11.033 |
| event_title | 0 |
| event_description | 862 |
| location_description | 102 |
| location_accuracy | 2 |
| landslide_category | 1 |
| landslide_trigger | 23 |
| landslide_size | 9 |
| landslide_setting | 69 |
| fatality_count | 1.385 |
| injury_count | 5.674 |
| storm_name | 10.456 |
| photo_link | 9.537 |
| notes | 10.716 |
| event_import_source | 1.563 |
| event_import_id | 1.562 |
| country_name | 1.562 |
| country_code | 1.562 |
| admin_division_name | 1.637 |
| admin_division_population | 1.562 |
| gazeteer_closest_point | 1.563 |
| gazeteer_distance | 1.562 |
| submitted_date | 10 |
| created_date | 1 |
| last_edited_date | 0 |
| longitude | 0 |
| latitude | 0 |

## Turunan untuk Redis

- Anggota sorted set fatality = 11.033 - 1.385 = 9.648

## Sebaran event_import_source

| Nilai | Jumlah |
|---|---|
| glc | 9.379 |
| (kosong) | 1.563 |
| test | 90 |
| Included as a subset of an article. more information may be found somewhere else | 1 |
