# Kontrak teknis UTS

Dokumen ini menetapkan **apa** yang harus dihasilkan setiap peran, bukan **bagaimana** kodenya ditulis.
Kalau kode dan kontrak berbeda, kontrak yang benar sampai diubah lewat pull request dan dicatat di `docs/keputusan.md`.

## 1. Jalur dan nama (sumber: `common/config.py`)

| Apa | Nilai |
|---|---|
| CSV mentah di HDFS | `hdfs://namenode:8020/glc/raw/Global_Landslide_Catalog_Export_rows.csv` |
| Tabel Delta | `hdfs://namenode:8020/glc/delta/glc` |
| Parquet baseline | `hdfs://namenode:8020/glc/parquet/glc_raw` |
| Ekspor Delta | `exports/delta/part-*.csv` |
| Ekspor Parquet | `exports/parquet/part-*.csv` |
| Ekspor Redis | `exports/redis/glc_redis.csv` |
| Kunci HASH Redis | `glc:v0:event:{event_id}` |
| Kunci sorted set Redis | `glc:v0:z:fatality` |
| Penanda versi Redis | `glc:current` |

## 2. Layanan Docker Compose

Konfigurasi ditulis dan dipegang Project Lead (`docker-compose.yml`, `docker/`). Penjelasan layanan dan cara pakai ada di `docker/README.md`.

| Layanan | Pengguna utama | Ketentuan |
|---|---|---|
| `namenode` | Storage Engineer B | Port 8020 (RPC) di jaringan compose dan 9870 (web) di komputer |
| `datanode` | Storage Engineer B | Replikasi 1 |
| `spark` | Storage Engineer B, Performance Analyst, Storage Engineer A | Menjalankan semua skrip Spark. Folder repo dipasang di `/app`. `PYTHONPATH=/app` |
| `redis` | Storage Engineer A | Redis 7, `--appendonly yes`, `--appendfsync everysec` |

Satu perintah `docker compose up -d --build` menyalakan semuanya. Versi image mengikuti `docs/versi.md`.
Setiap layanan dibatasi 4 GB RAM dan 2 CPU, sama untuk semua (D24). Klien Spark menulis dengan replikasi 1 karena DataNode hanya satu (D25).
Pemakai utama menguji layanannya di hari 1 dan melapor kalau konfigurasi perlu diubah.

## 3. Aturan baca CSV (`common/baca_csv.py`, Data Collection Engineer)

Tujuannya: isi sel masuk apa adanya. Fungsi minimal yang disediakan:

- `baca_csv_mentah(spark, jalur)` mengembalikan DataFrame 31 kolom asli.
- `tambah_tahun(df)` menambah kolom `tahun`.
- Daftar opsi tulis CSV untuk ekspor, dipakai skrip baca-keluar.

Opsi baca yang wajib:

| Opsi | Nilai | Alasan |
|---|---|---|
| Skema | 31 kolom, semuanya `StringType` | Tanpa konversi tipe |
| `header` | true, dan nama kolom harus sama dengan `KOLOM_ASLI` (`enforceSchema=false`) | Header berubah harus menggagalkan baca |
| `multiLine` | true | 7 record punya baris baru di dalam sel |
| `quote` dan `escape` | `"` dan `"` | Kutip di dalam sel ditulis dengan kutip ganda |
| `encoding` | UTF-8 | 3.509 record berisi karakter non-ASCII |
| `mode` | FAILFAST | Baris rusak tidak boleh dibuang diam-diam |
| `ignoreLeadingWhiteSpace`, `ignoreTrailingWhiteSpace` | false | Spasi bagian dari data |

Opsi tulis CSV untuk ekspor: `header` true, `quote` dan `escape` `"`, `encoding` UTF-8, dan dua opsi whitespace di atas false
(bawaan Spark memangkas spasi saat menulis). Ekspor memakai `coalesce(1)` agar hanya ada satu `part-*.csv`. Kalau ada kolom asli yang hilang di DataFrame, ekspor dibatalkan dengan `ValueError` dan tidak menulis apa pun (D26).

Kolom `tahun`:

- Diambil dari `event_date` yang berformat `MM/DD/YYYY hh:mm:ss AM` dengan regex `^\d{2}/\d{2}/(\d{4})`.
- Kalau tidak cocok, nilainya `tidak_diketahui`.
- Hanya dipakai untuk partisi. Tidak ikut diekspor dan tidak termasuk 31 kolom asli.

## 4. Kontrak per berkas

| Berkas | Pemilik | Masukan | Keluaran | Diterima kalau |
|---|---|---|---|---|
| `scripts/profil_csv.py` | Data Collection Engineer | CSV sumber | `docs/profil-data.md` | Semua angka di `docs/angka-acuan.md` terbukti |
| `common/baca_csv.py` | Data Collection Engineer | Spark dan jalur CSV | DataFrame | Memenuhi bagian 3 |
| `redis/smoke_test.py` | Storage Engineer A | Redis hidup | Pesan lulus atau kode keluar 1 | HASH dan sorted set bisa ditulis dan dibaca, AOF `everysec` terbaca |
| `delta/muat_raw.py` | Storage Engineer B | CSV di HDFS | Tabel Delta v0 | 11.033 baris, partisi `tahun`, **tepat satu commit**. Ada opsi muat ulang yang tetap menghasilkan satu commit |
| `parquet/muat_raw.py` | Performance Analyst | CSV di HDFS | Parquet Snappy | 11.033 baris, partisi `tahun`, opsi baca sama dengan Delta, ada opsi muat ulang |
| `redis/loader.py` | Storage Engineer A | Delta `versionAsOf 0` | Kunci Redis | 11.033 HASH, 9.648 anggota sorted set, `glc:current` = 0, aman dimuat ulang |
| `delta/baca_keluar.py` | Storage Engineer B | Delta `versionAsOf 0` | `exports/delta` | 31 kolom asli, riwayat Delta ditampilkan |
| `parquet/baca_keluar.py` | Performance Analyst | Parquet | `exports/parquet` | 31 kolom asli |
| `redis/ekspor.py` | Storage Engineer A | Semua HASH `glc:v0:event:*` | `exports/redis/glc_redis.csv` | 31 kolom asli, field yang tidak ada diisi kosong |
| `benchmark/cek_roundtrip.py` | Performance Analyst | CSV sumber dan satu ekspor | Laporan di terminal dan markdown | Memenuhi `docs/kontrak-roundtrip.md` |
| `benchmark/uji_asap.py` | Performance Analyst | Tiga storage | Cetakan konsistensi | Lookup `event_id` dan 10 skor korban jiwa teratas konsisten. **Tanpa catatan waktu resmi** |

## 5. Pemetaan Redis

- HASH menyimpan semua kolom asli yang **tidak kosong**, nilainya teks persis seperti di CSV.
- Sorted set hanya berisi baris yang `fatality_count`-nya terisi. Anggotanya `event_id`, skornya `fatality_count` sebagai angka.
  Jumlah anggota yang diharapkan 9.648 (11.033 - 1.385).
- Muat ulang aman: hapus semua kunci berawalan `glc:v0:` dan juga `glc:current` dengan `UNLINK`, tulis ulang, lalu tulis `glc:current` paling akhir (D22).
- Untuk UTS semua 31 kolom masuk HASH agar ekspor bisa dibandingkan baris demi baris. Pemetaan ringkas ditentukan ulang di UAS (lihat D5).
- Nama kunci di bagian 1 berlaku di UTS. Tabel 9 di Rancangan (`glc:v{n}:ev:`, `top:fatal`, kunci per negara) berlaku di UAS (lihat D23).

## 6. Skenario S2 (ditunda ke UAS)

- UTS hanya memakai S1: 11.033 baris, 31 kolom asli. S2 tidak dibuat dan tidak dimuat di UTS (keputusan D16).
- Generator dan dua kolom tambahan (`is_synthetic`, `source_event_id`) dikerjakan di UAS. Rumus `event_id` salinan sudah ditetapkan di Rancangan: `event_id asli + k x 1.000.000`. Catatan masalah rumus lama ada di D16.

## 7. Yang dilarang di UTS

- Mengubah isi sel, memangkas spasi, menyeragamkan huruf, mengganti format tanggal, atau mengisi nilai kosong.
- Mengganti `event_import_source` dari `test` menjadi `glc`, imputasi negara, atau revisi R1 sampai R5 apa pun.
- Menyimpan angka latensi atau throughput ke `results/`.
- Menjalankan `VACUUM`.
