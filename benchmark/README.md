# benchmark/ (Performance Analyst)

Di UTS folder ini berisi alat bukti, bukan pengukuran kinerja. Tidak ada angka latensi atau throughput yang disimpan, dan tidak ada berkas yang ditulis ke `results/` (D9, gate 9). Laporan bukti disimpan di `docs/bukti/`.

Status dokumen: hari 5 (final UTS).

---

## Yang Harus Kamu Tulis (Riwayat Tugas Harian)

| Hari | Berkas | Kontrak |
|---|---|---|
| **1** | `benchmark/cek_roundtrip.py` (versi awal) | Spesifikasi lengkap di `docs/kontrak-roundtrip.md`. Kerangka awal cukup menghitung baris, `event_id`, dan hash per baris. |
| **3** | `benchmark/cek_roundtrip.py` (lengkap) dan laporan | Jalankan pada ekspor Delta, Parquet, dan Redis. Simpan laporan di `docs/bukti/roundtrip_<storage>.md`. |
| **3** | `tests/test_roundtrip.py` | Uji otomatis untuk pembanding, kasus minimal tercantum di `docs/kontrak-roundtrip.md`. |
| **4** | `benchmark/uji_asap.py` | Lookup satu `event_id` dan 10 skor korban jiwa teratas dari tiga storage, hasilnya harus konsisten. Dijalankan dengan `docker compose exec -T spark python benchmark/uji_asap.py`, opsi `--event-id` untuk id lain dan `--log` untuk menyalin keluaran (tidak boleh ke `results/`). Bukti `docs/bukti/uji_asap.log`, uji gagal dan pembanding CSV di `docs/bukti/uji_asap_negatif.log`, uji unit `tests/test_uji_asap.py`. |
| **5** | `benchmark/periksa_penutupan.py` | Memeriksa `results/` bersih dan semua bukti Performance Analyst ada dan LULUS. |

---

## Daftar Berkas & Alat Bukti

| Berkas | Fungsi | Pembaca Data |
|---|---|---|
| `cek_roundtrip.py` | Membandingkan CSV sumber dengan CSV ekspor satu storage. Bukti inti UTS | Pustaka `csv` Python (D13), tanpa Spark |
| `uji_asap.py` | Lookup `event_id` dan 10 skor `fatality_count` teratas dari Delta, Parquet, dan Redis. Memeriksa kebenaran jawaban, bukan kecepatan | Spark dan redis-py |
| `periksa_penutupan.py` | Memeriksa `results/` bersih dan semua bukti Performance Analyst ada dan LULUS. Hanya membaca | Pustaka standar Python |

Pengujian otomatis ada di `tests/test_roundtrip.py` dan `tests/test_uji_asap.py` (spesifikasi di `docs/kontrak-roundtrip.md`).  
Jalankan dengan:
```bash
python -m unittest discover -s tests -v
```
*Uji otomatis tidak menulis ke `docs/bukti/`.*

---

## Spasi & Spesifikasi Skrip

### 1. `cek_roundtrip.py`

```bash
python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/<storage> --nama <storage>
```

#### Parameter CLI:

| Argumen | Keterangan |
|---|---|
| `--sumber` | CSV asli (sumber acuan). |
| `--ekspor` | Satu CSV atau folder berisi `part-*.csv`. Untuk Redis: `exports/redis/glc_redis.csv`. |
| `--nama` | Nama storage untuk laporan: `delta`, `parquet`, atau `redis`. |
| `--laporan` | Jalur laporan markdown. Relatif dihitung dari akar repo. Bawaan `docs/bukti/roundtrip_<nama>.md`. |
| `--jumlah-diharapkan` | Jumlah record sumber, bawaan `11033`. |
| `--multiline-diharapkan` | Jumlah record dengan baris baru di dalam sel, bawaan `7`. |

#### Tabel Tahapan Pemeriksaan (Wajib LULUS):

| No | Pemeriksaan | Detil Syarat |
|---|---|---|
| **0** | Struktur Berkas & Header | Header tepat 31 kolom asli (tanpa `tahun`), header setiap part sama, tidak ada baris kosong atau jumlah kolom salah (D21). Ekspor yang kehilangan kolom atau membawa `tahun` GAGAL. |
| **1** | Jumlah Record Sumber | Sama dengan 11.033. |
| **2** | Jumlah Record Ekspor | Sama dengan jumlah record sumber. |
| **3** | Himpunan `event_id` | Seluruh himpunan `event_id` sama persis. |
| **4** | Keunikan `event_id` | Tidak ada `event_id` ganda. |
| **5** | Integritas Hash Baris | SHA-256 per record sama (31 nilai urut `KOLOM_ASLI`, pemisah `\x1f`). |
| **6** | Validasi Multiline | Himpunan 7 record multiline sama dan hash-nya cocok. |
| **7** | Nilai Kosong per Kolom | Jumlah nilai kosong per kolom sama (spasi bukan kosong). |

**Hasil yang benar:** Tiap baris `[ LULUS ]`, penutup `KESIMPULAN <nama>: LULUS`, kode keluar `0`.  
Kalau ada yang gagal: Kode keluar `1` dan laporan memuat contoh `event_id` beserta kolom yang berbeda. Masukan yang tidak terbaca (jalur hilang, part kosong, bukan UTF-8) juga berkode keluar `1`.

> **Catatan Teknis:** Urutan kolom boleh berbeda, urutan record tidak dibandingkan. SHA-256 berkas ekspor boleh berbeda dari CSV sumber karena urutan record (D10 dan penelusuran di `docs/keputusan.md`). Yang dibuktikan adalah isi sel. Pengabaian CRLF tidak dipakai.

#### Eksekusi dalam Docker:

```bash
docker compose exec -T spark python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/delta --nama delta
docker compose exec -T spark python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/parquet --nama parquet
docker compose exec -T spark python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/redis/glc_redis.csv --nama redis
```

---

### 2. `uji_asap.py`

*Prasyarat:* Delta v0, Parquet, dan Redis sudah dimuat (`glc:current` = 0).

```bash
docker compose exec -T spark python benchmark/uji_asap.py --log docs/bukti/uji_asap.log
```

* `--log` **tidak boleh** menunjuk ke `results/` (kode keluar `2`). 
* Opsi `--event-id` mengganti daftar id bawaan (`4924 955 10979 236`: korban terbanyak, dua record multiline, dan satu tanpa `fatality_count`).

#### Bagian Pemeriksaan Uji Asap:

| Bagian | Isi Pengujian |
|---|---|
| **A. Kesiapan Sumber** | `fatality_count` terisi 9.648 di Delta dan Parquet, sorted set Redis 9.648 anggota, `glc:current` = `0`. |
| **B. Lookup `event_id`** | Lookup tiap `event_id`: 31 kolom sama di tiga storage (kosong = NULL = field tidak ada). |
| **C. Top 10 Skor Korban Jiwa** | 10 skor teratas sama di tiga storage. Id pada skor batas yang seri boleh berbeda urutan, selama anggota kelompok seri itu. |

**Hasil yang benar (kode keluar 0):** Semua `[ LULUS ]`, peringkat teratas `4924=5000, 6009=2100, 2218=1765, ...` dan penutup `KESIMPULAN uji asap: LULUS`.

---

### 3. `periksa_penutupan.py`

```bash
python benchmark/periksa_penutupan.py
```

Pemeriksaan gerbang UTS (Gate 4, 6, dan 9):
1. Folder `results/` hanya berisi `.gitkeep` atau `README.md`.
2. Laporan `roundtrip_delta.md`, `roundtrip_parquet.md`, dan `roundtrip_redis.md` berkesimpulan **LULUS**.
3. Log `docs/bukti/uji_asap.log` berkesimpulan **LULUS**.

**Hasil yang benar:** Semua `[ LULUS ]`, kode keluar `0`.

---

## Hal yang Perlu Diperhatikan

- **Aturan Pembanding:** Pembanding yang terlalu longgar lebih berbahaya daripada yang terlalu ketat. Kalau ragu, buat pemeriksaan gagal dan laporkan ke Project Lead.
- **Pembaruan Laporan Auto-generated:** Laporan round-trip dibuat ulang setiap `cek_roundtrip.py` dijalankan tanpa `--laporan` lain. Jalankan ulang setelah skrip ekspor berubah supaya laporan sesuai kode terbaru.
- **Independensi Alat Ukur:** Pembaca CSV sengaja menggunakan pustaka standar Python, bukan Spark (D13), supaya hasilnya tidak ikut terpengaruh oleh opsi baca Spark yang sedang diuji.
- **Batasan Tugas UTS:** Angka kinerja resmi (p50, p95, throughput) dikerjakan di UAS dan disimpan di `results/`.