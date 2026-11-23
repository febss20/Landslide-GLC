# Hasil Tabel Koreksi Revisi R1 sampai R5 (Kartu T4a)

Dokumen ini merangkum tabel koreksi Parquet yang dihasilkan oleh `scripts/data/revisi.py` dari tabel Delta `versionAsOf 0` pada keempat skenario (`s1` sampai `s4`), untuk varian `tersebar` (`/glc/uas/s{n}/koreksi/r{i}`) dan varian `terkumpul` (`/glc/uas/s{n}/koreksi_terkumpul/r{i}`, khusus R3 sampai R5 pada `tahun = 2010`).

Setiap tabel koreksi hanya menyimpan kolom `event_id`, `tahun`, dan kolom yang diubah oleh putaran terkait agar operasi `MERGE` Delta dan tulis ulang partisi Parquet tidak menimpa kolom lain. Seluruh lima putaran mengubah himpunan kolom yang saling lepas sehingga koreksi dari v0 setara dengan koreksi berurutan.

## 1. Ringkasan jumlah baris koreksi (K1 sampai K5 dan K10)

Pembulatan target R3 sampai R5 memakai rumus baku `int(jumlah_baris * persen / 100 + 0.5)` (bukan fungsi `round` Python yang membulatkan ke genap dan akan menghasilkan 5.516 untuk S2 R4).

| Putaran | Jenis perubahan | Proporsi / aturan | S1 (`11.033`) | S2 (`110.330`) | S3 (`551.650`) | S4 (`1.103.300`) |
|---|---|---|---|---|---|---|
| R1 | Data nyata (inferensi jarak) | Tetangga bernegara terdekat dalam 100 km | 1.508 | 15.080 | 75.400 | 150.800 |
| R2 | Data nyata (penanda impor) | `event_import_source = 'test'` menjadi `glc` | 90 | 900 | 4.500 | 9.000 |
| R3 (`tersebar` dan `terkumpul`) | Simulasi | 1% dari total baris | 110 | 1.103 | 5.517 | 11.033 |
| R4 (`tersebar` dan `terkumpul`) | Simulasi | 5% dari total baris | 552 | 5.517 | 27.583 | 55.165 |
| R5 (`tersebar` dan `terkumpul`) | Simulasi | 10% dari total baris | 1.103 | 11.033 | 55.165 | 110.330 |

Pada varian `terkumpul`, seluruh baris koreksi R3, R4, dan R5 berasal dari partisi tunggal `tahun = 2010` (`1.536` baris pada S1, `15.360` pada S2, `76.800` pada S3, dan `153.600` pada S4) dengan jumlah baris koreksi yang tepat sama dengan varian `tersebar`.

## 2. Batas interpretasi antara data nyata, inferensi, dan simulasi (D33)

1. **R1 adalah inferensi geografis, bukan koreksi faktual sumber resmi NASA.** Dari `1.562` baris S1 yang tidak memiliki `country_code` pada v0, sebanyak `1.508` baris memiliki tetangga bernegara dalam jari-jari haversine paling jauh 100 km (jari-jari bumi `6.371,0088` km, seri jarak dipecah dengan `event_id` terkecil), sedangkan `54` baris tetap kosong karena tidak memiliki tetangga dalam jarak 100 km. Lima negara pengisi terbanyak pada S1 adalah `US` (`613`), `IN` (`235`), `NP` (`67`), `CA` (`60`), dan `ID` (`55`). Angka `1.562` pada dokumen rancangan awal merupakan jumlah kandidat awal, bukan jumlah baris yang terisi pada batas 100 km. Untuk S2 sampai S4, nilai R1 diwariskan dari R1 S1 lewat `source_event_id` agar pergeseran koordinat sintetis tidak mengubah hasil penentuan negara.
2. **R2 adalah pembersihan penanda data.** Sebanyak `90` baris asli S1 (`90 x f` pada skenario lain) memiliki nilai `event_import_source = 'test'` dan dinormalisasi menjadi `glc`.
3. **R3, R4, dan R5 adalah revisi simulasi.** Ketiganya dipakai untuk menguji biaya revisi storage (Q5), time travel (Q6), dan kepekaan ringkasan analitik (B3). Nilai baru koordinat (R3), korban dan cedera (R4), serta pemicu dan ukuran (R5) tidak boleh dikutip sebagai temuan bencana nyata atau koreksi resmi katalog NASA GLC.

## 3. Aturan dan contoh 3 baris sebelum dan sesudah pada S1

Pemilihan baris R3 sampai R5 bersifat deterministik memakai `xxhash64(event_id, benih)` dengan benih `r3=3`, `r4=4`, `r5=5`, diurutkan menurut `(h, event_id)` sebelum `limit(n)`. Contoh di bawah diambil langsung dari tabel koreksi S1 (`tersebar`) dengan urutan `event_id` naik.

### R1. Pengisian `country_code` dan `country_name` (inferensi 100 km)

- Kolom tabel koreksi: `event_id`, `tahun`, `country_code`, `country_name`.
- Hasil S1: `1.508` baris terisi, `54` baris tetap kosong. Pengisi terbanyak: `US` (613), `IN` (235), `NP` (67), `CA` (60), `ID` (55).

| `event_id` | `tahun` | `country_code` v0 | `country_code` baru | `country_name` v0 | `country_name` baru |
|---|---|---|---|---|---|
| 7117 | 2015 | null | BR | null | Brazil |
| 7693 | 2015 | null | VN | null | Vietnam |
| 7696 | 2015 | null | BT | null | Bhutan |

### R2. Pembersihan `event_import_source`

- Kolom tabel koreksi: `event_id`, `tahun`, `event_import_source`.
- Aturan: baris dengan `event_import_source = 'test'` diubah menjadi `glc` (`90` baris pada S1).

| `event_id` | `tahun` | `event_import_source` v0 | `event_import_source` baru |
|---|---|---|---|
| 13 | 2007 | test | glc |
| 27 | 2007 | test | glc |
| 39 | 2007 | test | glc |

### R3. Simulasi pergeseran koordinat dan ketelitian lokasi (1%)

- Kolom tabel koreksi: `event_id`, `tahun`, `latitude`, `longitude`, `location_accuracy`.
- Aturan: `latitude` ditambah `0,001` (dikurangi `0,001` bila melewati `90`), `longitude` ditambah `0,001` (dikurangi `0,001` bila melewati `180`), dan `location_accuracy` menjadi `exact` (`110` baris pada S1).

| `event_id` | `tahun` | `latitude` v0 | `latitude` baru | `longitude` v0 | `longitude` baru | `location_accuracy` v0 | `location_accuracy` baru |
|---|---|---|---|---|---|---|---|
| 80 | 2007 | 28.9973 | 28.9983 | 101.5333 | 101.5343 | 10km | exact |
| 224 | 2007 | 11.2415 | 11.2425 | -60.6742 | -60.6732 | 25km | exact |
| 375 | 2007 | 19.4272 | 19.4282 | -155.8801 | -155.8791 | 5km | exact |

### R4. Simulasi revisi `fatality_count` dan `injury_count` (5%)

- Kolom tabel koreksi: `event_id`, `tahun`, `fatality_count`, `injury_count`.
- Aturan: nilai terisi ditambah `1`, nilai null menjadi `0`, berlaku untuk `fatality_count` dan `injury_count` (`552` baris pada S1).

| `event_id` | `tahun` | `fatality_count` v0 | `fatality_count` baru | `injury_count` v0 | `injury_count` baru |
|---|---|---|---|---|---|
| 2 | 2007 | null | 0 | null | 0 |
| 6 | 2007 | 13 | 14 | null | 0 |
| 24 | 2007 | null | 0 | null | 0 |

### R5. Simulasi revisi `landslide_trigger` dan `landslide_size` (10%)

- Kolom tabel koreksi: `event_id`, `tahun`, `landslide_trigger`, `landslide_size`.
- Aturan: `landslide_trigger` menjadi `rain` bila `unknown` dan menjadi `unknown` untuk nilai lain. `landslide_size` menjadi `medium` bila `unknown` dan menjadi `unknown` untuk nilai lain (`1.103` baris pada S1).

| `event_id` | `tahun` | `landslide_trigger` v0 | `landslide_trigger` baru | `landslide_size` v0 | `landslide_size` baru |
|---|---|---|---|---|---|
| 4 | 2007 | rain | unknown | medium | unknown |
| 11 | 2007 | downpour | unknown | medium | unknown |
| 14 | 2007 | rain | unknown | medium | unknown |
