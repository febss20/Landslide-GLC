# benchmark/ (Performance Analyst)

Di UTS folder ini berisi alat bukti, bukan pengukuran kinerja. Tidak ada angka latensi atau throughput yang disimpan, dan tidak ada berkas yang ditulis ke `results/` (D9, gate 9). Laporan bukti disimpan di `docs/bukti/`.

Status dokumen: hari 5 (final UTS).

## Yang harus kamu tulis

| Hari | Berkas | Kontrak |
|---|---|---|
| 1 | `benchmark/cek_roundtrip.py` (versi awal) | Spesifikasi lengkap di `docs/kontrak-roundtrip.md`. Kerangka awal cukup menghitung baris, `event_id`, dan hash per baris. |
| 3 | `benchmark/cek_roundtrip.py` (lengkap) dan laporan | Jalankan pada ekspor Delta, Parquet, dan Redis. Simpan laporan di `docs/bukti/roundtrip_<storage>.md`. |
| 3 | `tests/test_roundtrip.py` | Uji otomatis untuk pembanding, kasus minimal tercantum di `docs/kontrak-roundtrip.md`. |
| 4 | `benchmark/uji_asap.py` | Lookup satu `event_id` dan 10 skor korban jiwa teratas dari tiga storage, hasilnya harus konsisten. Dijalankan dengan `docker compose exec -T spark python benchmark/uji_asap.py`, opsi `--event-id` untuk id lain dan `--log` untuk menyalin keluaran (tidak boleh ke `results/`). Bukti `docs/bukti/uji_asap.log`, uji gagal dan pembanding CSV di `docs/bukti/uji_asap_negatif.log`, uji unit `tests/test_uji_asap.py`. |
| 5 | `benchmark/periksa_penutupan.py`, `tests/test_periksa_penutupan.py` | Memeriksa `results/` bersih, isi tiga laporan round-trip, log uji asap, opsi baca Delta dan Parquet yang sama, dan kesegaran bukti. Opsi `--jalankan-ulang` menjalankan ulang storage. 42 uji, termasuk kasus yang harus GAGAL. |

## Daftar berkas

| Berkas | Fungsi | Pembaca data |
|---|---|---|
| `cek_roundtrip.py` | Membandingkan CSV sumber dengan CSV ekspor satu storage. Bukti inti UTS | Pustaka `csv` Python (D13), tanpa Spark |
| `uji_negatif.py` | Merusak salinan ekspor dengan delapan cara dan memastikan `cek_roundtrip.py` menyatakan GAGAL untuk tiap kerusakan. Salinan utuh harus LULUS. Bukti pembanding tidak longgar | Pustaka standar Python |
| `uji_asap.py` | Lookup `event_id` dan 10 skor `fatality_count` teratas dari Delta, Parquet, dan Redis. Memeriksa kebenaran jawaban, bukan kecepatan | Spark dan redis-py |
| `periksa_penutupan.py` | Memeriksa `results/` bersih, isi laporan round-trip, log uji asap, opsi baca Delta dan Parquet, dan kesegaran bukti. Hanya membaca, kecuali dengan `--jalankan-ulang` | Pustaka standar Python |

Pengujian otomatis ada di `tests/test_roundtrip.py`, `tests/test_uji_asap.py`, dan `tests/test_periksa_penutupan.py` (spesifikasi di `docs/kontrak-roundtrip.md`).

Jalankan dengan:
```bash
python -m unittest discover -s tests -v
```
*Uji otomatis tidak menulis ke `docs/bukti/`.*

## Spesifikasi skrip

### 1. `cek_roundtrip.py`

```bash
python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/<storage> --nama <storage>
```

#### Parameter

| Argumen | Keterangan |
|---|---|
| `--sumber` | CSV asli (sumber acuan). |
| `--ekspor` | Satu CSV atau folder berisi `part-*.csv`. Untuk Redis: `exports/redis/glc_redis.csv`. |
| `--nama` | Nama storage untuk laporan: `delta`, `parquet`, atau `redis`. |
| `--laporan` | Jalur laporan markdown. Relatif dihitung dari akar repo. Bawaan `docs/bukti/roundtrip_<nama>.md`. |
| `--jumlah-diharapkan` | Jumlah record sumber, bawaan `11033`. |
| `--multiline-diharapkan` | Jumlah record dengan baris baru di dalam sel, bawaan `7`. |

#### Pemeriksaan (semuanya harus LULUS)

| No | Pemeriksaan | Syarat |
|---|---|---|
| 0 | Struktur berkas dan header | Header tepat 31 kolom asli (tanpa `tahun`), header setiap part sama, tidak ada baris kosong atau jumlah kolom salah (D21). Ekspor yang kehilangan kolom atau membawa `tahun` GAGAL. |
| 1 | Jumlah record sumber | Sama dengan 11.033. |
| 2 | Jumlah record ekspor | Sama dengan jumlah record sumber. |
| 3 | Himpunan `event_id` | Seluruh himpunan `event_id` sama persis. |
| 4 | Keunikan `event_id` | Tidak ada `event_id` ganda. |
| 5 | Hash baris | SHA-256 per record sama (31 nilai urut `KOLOM_ASLI`, pemisah `\x1f`). |
| 6 | Record multiline | Himpunan 7 record multiline sama dan hash-nya cocok. |
| 7 | Nilai kosong per kolom | Jumlah nilai kosong per kolom sama (spasi bukan kosong). |

Hasil yang benar: tiap baris `[ LULUS ]`, penutup `KESIMPULAN <nama>: LULUS`, kode keluar `0`.

Kalau ada yang gagal: Kode keluar `1` dan laporan memuat contoh `event_id` beserta kolom yang berbeda. Masukan yang tidak terbaca (jalur hilang, part kosong, bukan UTF-8) juga berkode keluar `1`.

> Catatan teknis: urutan kolom boleh berbeda, urutan record tidak dibandingkan. SHA-256 berkas ekspor boleh berbeda dari CSV sumber karena urutan record (D10 dan penelusuran di `docs/keputusan.md`). Yang dibuktikan adalah isi sel. Pengabaian CRLF tidak dipakai.

#### Menjalankan di container

```bash
docker compose exec -T spark python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/delta --nama delta
docker compose exec -T spark python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/parquet --nama parquet
docker compose exec -T spark python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/redis/glc_redis.csv --nama redis
```

### 2. `uji_negatif.py`

```bash
docker compose exec -T spark python benchmark/uji_negatif.py --ekspor exports/delta
```

Delapan kerusakan: `ubah_satu_sel`, `hapus_satu_baris`, `tambah_kolom_tahun`, `hapus_kolom_event_time`, `ratakan_sel_multiline`, `kosong_jadi_spasi`, `kosong_jadi_nol`, `baris_ganda`. Hasil yang benar: salinan utuh LULUS, tiap kerusakan `GAGAL, sesuai harapan`, dan penutup `HASIL UJI NEGATIF: LULUS`. Kode keluar 1 berarti ada kerusakan yang lolos, yaitu pembandingnya terlalu longgar. Ekspor aslinya tidak diubah. Bukti `docs/bukti/uji_negatif.log`, uji unit `tests/test_uji_negatif.py`.

### 3. `uji_asap.py`

*Prasyarat:* Delta v0, Parquet, dan Redis sudah dimuat (`glc:current` = 0).

```bash
docker compose exec -T spark python benchmark/uji_asap.py --log docs/bukti/uji_asap.log
```

- `--log` tidak boleh menunjuk ke `results/` (kode keluar `2`).
- Opsi `--event-id` mengganti daftar id bawaan (`4924 955 10979 236`: korban terbanyak, dua record multiline, dan satu tanpa `fatality_count`).

#### Bagian uji asap

| Bagian | Isi |
|---|---|
| A. Kesiapan sumber | `fatality_count` terisi 9.648 di Delta dan Parquet, sorted set Redis 9.648 anggota, `glc:current` = `0`. |
| B. Lookup `event_id` | Lookup tiap `event_id`: 31 kolom sama di tiga storage (kosong = NULL = field tidak ada). |
| C. Top 10 korban jiwa | 10 skor teratas sama di tiga storage. Id pada skor batas yang seri boleh berbeda urutan, selama anggota kelompok seri itu. |

Hasil yang benar (kode keluar 0): semua `[ LULUS ]`, peringkat teratas `4924=5000, 6009=2100, 2218=1765, ...` dan penutup `KESIMPULAN uji asap: LULUS`.

### 4. `periksa_penutupan.py`

```bash
python benchmark/periksa_penutupan.py                    # hanya membaca berkas
python benchmark/periksa_penutupan.py --ketat            # bukti basi dianggap GAGAL
python benchmark/periksa_penutupan.py --jalankan-ulang   # juga menjalankan ulang storage
```

Pemeriksaan penutupan UTS, mendukung gate 9, gate 6, dan sebagian gate 4:
1. Folder `results/` hanya berisi `.gitkeep` atau `README.md` (gate 9).
2. Laporan `roundtrip_delta.md`, `roundtrip_parquet.md`, dan `roundtrip_redis.md` (gate 6). Tiap laporan harus berjudul storage yang sama dengan nama berkasnya, bersumber dari CSV asli, berkesimpulan LULUS, dan memuat pemeriksaan nomor 0 sampai 7 masing-masing tepat sekali dan semuanya LULUS. Kesimpulan LULUS dengan satu baris GAGAL ditolak.
3. Log `docs/bukti/uji_asap.log` berkesimpulan LULUS, tanpa baris `[ GAGAL ]`, dan memuat hasil lookup dan top 10 (tugas hari 4).
4. `delta/muat_raw.py` dan `parquet/muat_raw.py` sama-sama membaca CSV lewat `baca_csv_mentah` tanpa membaca CSV langsung, dan `common/baca_csv.py` menetapkan `multiLine` true (sebagian gate 4). Bagian gate 4 yang lain, yaitu 11.033 baris di Parquet, dibuktikan `roundtrip_parquet.md` dan `muat_parquet.log`.
5. Kesegaran bukti: laporan dan log tidak boleh lebih tua dari kode yang menghasilkannya. Waktu sebuah berkas adalah waktu komit terakhirnya, atau waktu ubah berkas kalau ada perubahan yang belum dikomit. Stempel waktu di dalam laporan tidak dipakai karena zona waktunya berbeda antar komputer. Bukti yang lebih tua diberi PERINGATAN dan tidak mengubah kesimpulan, kecuali dengan `--ketat`. Peringatan hanya berarti bukti belum dibuat dari kode terbaru, bukan bahwa bukti salah. Tanpa git, kesegaran tidak diketahui.

Hasil yang benar: semua `[ LULUS ]`, kode keluar `0`.

Opsi `--jalankan-ulang` memerlukan `docker compose`, layanan menyala, dan data sudah dimuat di Delta, Parquet, dan Redis. Ia mengekspor ulang tiga storage, menjalankan round-trip, hash acuan, dan uji asap, lalu menilai hasilnya dengan pemeriksaan yang sama. Semua keluaran ditulis ke `exports/uji_penutupan` lewat `EXPORT_DIR` dan `--laporan`, jadi `exports/` dan `docs/bukti/` lain tidak tertimpa. Folder itu dihapus setelah selesai. Kalau sudah ada, skrip berhenti dan tidak menghapus apa pun. Satu kali jalan butuh beberapa menit.

Batas: opsi `--jalankan-ulang` tidak memperbarui laporan di `docs/bukti/`. Laporan yang basi tetap perlu dijalankan ulang dengan `cek_roundtrip.py` biasa. Hasil jalan ulang manual ada di `docs/bukti/verifikasi_gate_uts.log`.

## Hal yang perlu diperhatikan

- Aturan pembanding: pembanding yang terlalu longgar lebih berbahaya daripada yang terlalu ketat. Kalau ragu, buat pemeriksaan gagal dan laporkan ke Project Lead.
- Pembaruan laporan: laporan round-trip dibuat ulang setiap `cek_roundtrip.py` dijalankan tanpa `--laporan` lain. Jalankan ulang setelah skrip ekspor berubah supaya laporan sesuai kode terbaru.
- Independensi alat ukur: pembaca CSV sengaja menggunakan pustaka standar Python, bukan Spark (D13), supaya hasilnya tidak ikut terpengaruh oleh opsi baca Spark yang sedang diuji.
- Batasan tugas UTS: angka kinerja resmi (p50, p95, throughput) dikerjakan di UAS dan disimpan di `results/`.