# Catatan keputusan

Dipegang Project Lead. Setiap keputusan teknis, perubahan kontrak, dan selisih yang ditemukan dicatat di sini.

## Checksum data masukan

| Berkas | SHA-256 | Dicatat oleh |
|---|---|---|
| `data/raw/Global_Landslide_Catalog_Export_rows.csv` (8.479.717 byte) | `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04` | Project Lead, 28 Oktober 2026 |

Checksum salinan di HDFS dicatat Data Collection Engineer di `docs/data.md` pada hari 2 dan harus sama dengan nilai di atas.

## Keputusan

| No | Keputusan | Alasan |
|---|---|---|
| D1 | UTS hanya sampai data masuk dan keluar tanpa cleaning. Cleaning, R1 sampai R5, Delta v1 sampai v5, S3 dan S4, serta pengujian ditunda ke UAS | Permintaan dosen untuk progres UTS |
| D2 | Semua 31 kolom disimpan sebagai teks | Konversi tipe termasuk cleaning dan bisa mengubah nilai |
| D3 | Kolom `tahun` ditambah hanya untuk partisi, tidak ikut diekspor | Partisi per tahun sesuai Rancangan tanpa mengubah kolom asli |
| D4 | Nilai kosong: `null` di Delta dan Parquet, tidak disimpan di HASH Redis, kembali jadi string kosong saat ekspor | Perbandingan memakai nilai sel sehingga kosong dan null setara |
| D5 | Redis menyimpan semua kolom asli yang tidak kosong di UTS, termasuk teks panjang | Dibutuhkan agar ekspor Redis bisa dibandingkan baris demi baris. Rancangan menyebut teks panjang tidak disimpan di Redis, jadi pemetaan ringkas ditentukan ulang di UAS |
| D6 | Sorted set hanya berisi baris dengan `fatality_count` terisi, diharapkan 9.648 anggota | 11.033 dikurangi 1.385 baris kosong |
| D7 | Skor sorted set diubah ke angka. Nilai di HASH tetap teks | Sorted set butuh skor numerik. Hanya indeks yang berubah |
| D8 | Parquet baseline dikerjakan Performance Analyst, sesuai tab Rencana UTS Baru | Tab Pembagian Peran di GDocs masih menaruhnya di Storage Engineer B dan belum diselaraskan |
| D9 | Tidak ada angka kinerja resmi di UTS. Laporan round-trip disimpan di `docs/bukti/`, bukan `results/` | Pengujian resmi ada di UAS dan gate 9 meminta `results/` bersih |
| D10 | Opsi pengabaian CRLF pada pembanding hanya boleh dipakai bila selisih terbukti dari penulis CSV, dan wajib dicatat di tabel selisih di bawah | Menghindari menyembunyikan selisih nyata |
| D11 | Folder `delta/` dan `redis/` tidak punya `__init__.py` dan skripnya dijalankan langsung, bukan dengan `python -m` | Menghindari bentrok impor dengan paket `delta-spark` dan `redis-py` |
| D12 | Project Lead tidak menulis kode peran lain. Repositori dimulai dari kontrak dan dokumen, kode ditulis pemilik peran | Riwayat commit harus mencerminkan pembagian peran |
| D13 | Pembaca CSV di pembanding memakai pustaka standar Python, bukan Spark | Menjaga pembanding independen dari opsi baca Spark yang sedang diuji |
| D14 | Konfigurasi Docker Compose (`docker-compose.yml`, `docker/`) ditulis dan dipegang Project Lead. Storage Engineer A dan B menjalankan dan menguji, lalu melapor | Berkas dipakai semua peran, rencana hari 1 menugaskan lead mengunci versi image, dan satu pemilik mencegah konflik penggabungan |
| D15 | HDFS tidak memakai volume. Data HDFS hilang saat container dihapus dan dimuat ulang dari CSV | Menghindari masalah izin volume pada image Hadoop. Muat ulang murah (11.033 baris) |

## Selisih yang ditemukan saat uji baca balik

| Tanggal | Storage | Selisih | Penyebab | Tindakan | Memakai pengabaian CRLF |
|---|---|---|---|---|---|
| | | | | | |

## Perubahan kontrak

| Tanggal | Bagian | Perubahan | Alasan | Disetujui oleh |
|---|---|---|---|---|
| | | | | |
