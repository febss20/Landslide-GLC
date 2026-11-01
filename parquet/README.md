# parquet/ (Performance Analyst)

Baseline HDFS + Parquet: dasar pembanding untuk Delta Lake di UAS. Di UTS folder ini hanya membuktikan satu hal: CSV mentah GLC bisa masuk ke Parquet di HDFS lalu keluar lagi dengan isi sel yang sama persis.

Status dokumen: hari 5 (final UTS). Pemilik: Performance Analyst (keputusan D8). Tab Pembagian Peran di GDocs masih menaruh Parquet di Storage Engineer B dan belum diselaraskan.

---

## Yang Harus Kamu Tulis (Riwayat Tugas Harian)

| Hari | Berkas | Kontrak |
|---|---|---|
| **2** | `parquet/muat_raw.py` | CSV di HDFS jadi Parquet di `PARQUET_RAW`, kompresi Snappy, partisi `tahun`, 11.033 baris. Opsi baca **identik** dengan Delta karena memakai `common/baca_csv.py`. Ada opsi muat ulang (`--muat-ulang`). |
| **3** | `parquet/baca_keluar.py` | Baca Parquet dan ekspor 31 kolom asli ke `exports/parquet`. |
| **5** | `parquet/README.md` | Dokumentasi baseline (alasan memilih Snappy dan partisi tahun, serta cara muat ulang) ditulis di folder ini pada hari 5. |

 Pembanding dan uji asap ada di `benchmark/README.md`.

---

## Ringkasan Berkas

| Berkas | Fungsi | Masukan | Keluaran |
|---|---|---|---|
| `parquet/muat_raw.py` | CSV mentah di HDFS menjadi Parquet Snappy berpartisi `tahun`, lalu baca balik dan periksa angka acuan | `RAW_CSV` | `PARQUET_RAW` |
| `parquet/baca_keluar.py` | Baca Parquet, periksa sebelum menulis, ekspor 31 kolom asli ke CSV | `PARQUET_RAW` | `exports/parquet/part-*.csv` |

Semua jalur berasal dari `common/config.py`. Semua pembacaan CSV lewat `common/baca_csv.py` (`baca_csv_mentah`, `tambah_tahun`, `tulis_csv_ekspor`). SparkSession dibuat oleh `common/spark.py` dengan `delta=False`.

| Nama Konfigurasi | Nilai Jalur / Path |
|---|---|
| `RAW_CSV` | `hdfs://namenode:8020/glc/raw/Global_Landslide_Catalog_Export_rows.csv` |
| `PARQUET_RAW` | `hdfs://namenode:8020/glc/parquet/glc_raw` |
| `EXPORT_PARQUET` | `/app/exports/parquet` di container, `./exports/parquet` di komputer |

---

## Keputusan Desain & Arsitektur

| Keputusan | Alasan / Keterangan |
|---|---|
| **Konsistensi Opsi Baca** | Parquet dan Delta harus dimuat dari opsi baca yang sama (`common/baca_csv.py`: `multiLine`, `quote` dan `escape` `"`, UTF-8, `FAILFAST`, tanpa trim). Kalau opsi baca berbeda, perbandingan Delta dan Parquet di UAS menjadi tidak adil. Tanpa `multiLine`, 7 record bernilai baris baru terpecah. |
| **Tipe Data String/Teks** | Semua 31 kolom bertipe teks. Konversi tipe termasuk cleaning dan bisa mengubah nilai (D2). |
| **Kompresi Snappy** | Kompresi Snappy ditetapkan eksplisit lewat `option("compression", "snappy")`. Rancangan menetapkan Parquet Snappy sebagai baseline. Snappy juga kompresi bawaan Spark untuk Parquet. Bahwa berkas tabel Delta juga `.snappy.parquet` dibuktikan ulang di UAS saat ukuran disk dibandingkan. |
| **Partisi Tahun** | Partisi `tahun` (21 folder `tahun=YYYY`). Sama dengan partisi tabel Delta, supaya selisih hasil di UAS berasal dari transaction log, bukan dari tata letak berkas. Kolom `tahun` hanya untuk partisi dan tidak diekspor (D3). |
| **Proteksi Penulisan** | Menggunakan `mode("errorifexists")`. Tidak mungkin menimpa tujuan tanpa sengaja. Muat ulang harus eksplisit menggunakan parameter. |
| **Penanganan Kosong (NULL)** | Nilai kosong menjadi NULL di Parquet dan kembali menjadi string kosong saat ekspor (D4). Perbandingan memakai nilai sel. |

---

## Cara Menjalankan (Prosedur Eksekusi CLI)

Dari akar repositori. Di PowerShell, tulis setiap perintah dalam satu baris.

> **Prasyarat:** Layanan menyala dan CSV sudah ada di HDFS (`python scripts/salin_ke_hdfs.py`).  
> *Catatan:* Isi HDFS hilang kalau container dibuat ulang (`docker compose down`, D15). Pakai `stop` dan `start`, dan itu pun bukan jaminan, jadi muat ulang dari CSV bila perlu.

### 1. Muat Data (`muat_raw.py`)

```bash
docker compose exec -T spark python parquet/muat_raw.py
```

**Hasil yang benar (kode keluar 0):**

```text
[*] Sumber CSV : hdfs://namenode:8020/glc/raw/Global_Landslide_Catalog_Export_rows.csv
[*] Tujuan     : hdfs://namenode:8020/glc/parquet/glc_raw
[*] Menulis Parquet (Snappy, partisi tahun) ...
[*] Verifikasi baca balik
======================================================================
[ LULUS ] Jumlah baris: diharapkan 11033, didapat 11033
[ LULUS ] Kolom: 32 kolom (31 asli + tahun)
[ LULUS ] event_id unik: diharapkan 11033, didapat 11033
[ LULUS ] Jumlah partisi tahun: diharapkan 21, didapat 21
[ LULUS ] Tahun tidak_diketahui: diharapkan 0, didapat 0
[ LULUS ] Record multiline: diharapkan 7, didapat 7
[ LULUS ] fatality_count terisi: diharapkan 9648, didapat 9648
======================================================================
KESIMPULAN muat Parquet: LULUS
```

Cek di HDFS: Ada 21 folder `tahun=`, berkas berakhiran `.snappy.parquet`, dan ukurannya sekitar 4,1 MB (CSV mentah sekitar 8,1 MB). Ukuran ini hanya catatan observasi, bukan angka kinerja resmi.

```bash
docker compose exec -T namenode hdfs dfs -du -s -h /glc/parquet/glc_raw
```

### 2. Opsi Muat Ulang (`--muat-ulang`)

```bash
docker compose exec -T spark python parquet/muat_raw.py --muat-ulang
```

| Situasi | Perilaku | Kode Keluar |
|---|---|---|
| Tujuan belum ada | Menulis dan memverifikasi | `0` kalau lulus, `1` kalau ada pemeriksaan gagal |
| Tujuan sudah ada, tanpa `--muat-ulang` | Berhenti, tidak menimpa, mencetak `Tujuan sudah ada ... Pakai --muat-ulang` | `1` |
| Tujuan sudah ada, dengan `--muat-ulang` | Menghapus folder lama, menulis ulang, memverifikasi | `0` kalau lulus |
| CSV mentah tidak ada di HDFS | Berhenti sebelum menyentuh Parquet, mencetak petunjuk | `1` |

Muat ulang aman dijalankan berkali-kali: hasil akhir tetap 11.033 baris, 21 partisi (`docs/bukti/muat_parquet.log`).

### 3. Baca Keluar (`baca_keluar.py`)

```bash
docker compose exec -T spark python parquet/baca_keluar.py
```

Skrip memeriksa lebih dulu dan tidak menulis CSV bila ada yang tidak sesuai. **Hasil yang benar (kode keluar 0):**

```text
============================================================
Masukan          : hdfs://namenode:8020/glc/parquet/glc_raw
Jumlah baris     : 11033 (diharapkan 11033)
Kolom hilang     : tidak ada
Kolom tak dikenal: tidak ada
Record multiline : 7 (diharapkan 7) ['955', '4713', '7148', '10276', '10568', '10799', '10979']
============================================================
Berkas ekspor    : /app/exports/parquet/part-....csv (8479717 byte)
[ LULUS ] Ekspor 31 kolom asli ditulis ke: /app/exports/parquet
```

Ekspor memakai `coalesce(1)`, jadi harus ada tepat satu `part-*.csv`. Kolom `tahun` dibuang oleh `tulis_csv_ekspor`, sehingga ekspor berisi tepat 31 kolom asli.

### 4. Bukti Sama Persis (Cek Round-trip)

```bash
docker compose exec -T spark python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/parquet --nama parquet
```

Harus mencetak `[ LULUS ]` untuk pemeriksaan 0 sampai 7 dan `KESIMPULAN parquet: LULUS`. Laporan tertulis ke `docs/bukti/roundtrip_parquet.md`. Rincian pemeriksaan ada di `benchmark/README.md`.

---

## Keterbatasan Operasional

- Pemeriksaan di `muat_raw.py` memeriksa jumlah, bukan jumlah nilai kosong per kolom seperti `delta/muat_raw.py`. Celah itu ditutup oleh pemeriksaan 7 di `cek_roundtrip.py`.
- Spark berjalan mode lokal dan HDFS satu DataNode dengan replikasi 1. Ini satu mesin, bukan cluster.
- Semua uji dijalankan di satu komputer (Windows 11 dengan Docker Desktop).
- Belum ada: penulisan ulang partisi untuk revisi, Q1 sampai Q6, dan angka kinerja. Semuanya milik UAS.

---

## Hal yang Dilarang di UTS

1. Mengubah isi sel.
2. Memangkas spasi (*trimming*).
3. Mengisi nilai kosong (*imputation*).
4. Menyimpan angka latensi atau throughput ke `results/`.
5. Menjalankan `VACUUM` (tidak berlaku untuk Parquet, tetapi aturannya sama untuk semua storage).