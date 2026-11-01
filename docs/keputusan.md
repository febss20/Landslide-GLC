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
| D8 | Parquet baseline dikerjakan Performance Analyst, sesuai tab Rencana UTS Baru | Tab Pembagian Peran di GDocs juga menaruhnya di Performance Analyst (diperiksa 1 November 2026), jadi kedua tab sudah sama |
| D9 | Tidak ada angka kinerja resmi di UTS. Laporan round-trip disimpan di `docs/bukti/`, bukan `results/` | Pengujian resmi ada di UAS dan gate 9 meminta `results/` bersih |
| D10 | Opsi pengabaian CRLF pada pembanding hanya boleh dipakai bila selisih terbukti dari penulis CSV, dan wajib dicatat di tabel selisih di bawah | Menghindari menyembunyikan selisih nyata |
| D11 | Folder `delta/` dan `redis/` tidak punya `__init__.py` dan skripnya dijalankan langsung, bukan dengan `python -m` | Menghindari bentrok impor dengan paket `delta-spark` dan `redis-py` |
| D12 | Project Lead tidak menulis kode peran lain. Repositori dimulai dari kontrak dan dokumen, kode ditulis pemilik peran | Riwayat commit harus mencerminkan pembagian peran |
| D13 | Pembaca CSV di pembanding memakai pustaka standar Python, bukan Spark | Menjaga pembanding independen dari opsi baca Spark yang sedang diuji |
| D14 | Konfigurasi Docker Compose (`docker-compose.yml`, `docker/`) ditulis dan dipegang Project Lead. Storage Engineer A dan B menjalankan dan menguji, lalu melapor | Berkas dipakai semua peran, rencana hari 1 menugaskan lead mengunci versi image, dan satu pemilik mencegah konflik penggabungan |
| D15 | HDFS tidak memakai volume. Data HDFS hilang saat container dihapus dan dimuat ulang dari CSV | Menghindari masalah izin volume pada image Hadoop. Muat ulang murah (11.033 baris) |
| D16 | Skenario S2 (10x) ditunda seluruhnya ke UAS dan dihapus dari lingkup UTS. Generator dan kolom `is_synthetic` serta `source_event_id` dikerjakan di UAS. UTS hanya memakai S1 (11.033 baris, 31 kolom asli) | Header `baca_csv.py` dikunci ke 31 kolom asli, sehingga S2 dengan dua kolom tambahan akan gagal dibaca. Rumus di Rancangan (`event_id asli x 1.000 + k`) juga bermasalah: menghasilkan 97 `event_id` salinan yang sama dengan `event_id` asli di S2 dan 1.081 di S4, dan 10.043 dari 11.033 `event_id` asli bernilai 1.000 ke atas sehingga tidak bisa dibedakan dari salinan. Rumus pengganti `event_id asli + k x 1.000.000` (k = 0 untuk baris asli) sudah dipakai di Rancangan (0 tabrakan dan 0 id ganda sampai k = 99). Generator dan pemuatannya dikerjakan di UAS. Usulan awal dari Data Collection Engineer |
| D17 | "Cleaning" dimaknai sebagai perbaikan isi data dalam konteks data engineering (mengisi nilai kosong, mengubah tipe, menyeragamkan penulisan), bukan preprocessing untuk ML. UTS tidak melakukan cleaning sama sekali dan Delta v0 menyimpan data mentah. Skrip cleaning dan data bersih S1 sampai S4 dikerjakan di UAS. R1 dan R2 tergolong cleaning menurut makna ini sehingga menunggu konfirmasi dosen. | Permintaan dosen "tanpa cleaning" berlaku pada tahap data masuk dan keluar. Proyek tidak memiliki komponen ML. MERGE dan time travel tetap teruji dengan R3 sampai R5 karena tidak bergantung pada jenis perubahan |
| D18 | Hasil tinjauan pekerjaan Data Collection Engineer: kode `generate.py` dipertahankan sebagai prototipe UAS dan disesuaikan dengan kontrak terbaru (rumus `event_id asli + k x 1.000.000`, akhir baris LF, longitude dalam batas, `target_korban` dihitung dari sumber). Bagian S2 di `data.md` dipindah ke catatan prototipe UAS. `hash_acuan.py periksa` wajib mendeteksi baris ganda. Rincian di `tinjauan-dce.md` | Audit membuktikan angka profil, hash acuan, dan checksum S2 benar. Perbedaan muncul karena D16 dan rumus Rancangan ditetapkan setelah pekerjaan dimulai. Mengembalikan S2 ke UTS menambah beban muat dan uji tiga storage dalam 5 hari tanpa diminta dosen |
| D19 | Perubahan pada `scripts/data/generate.py`, `scripts/hash_acuan.py`, `docs/data.md`, dan `tests/test_hash_acuan.py` dari tinjauan D18 ditulis langsung oleh Project Lead atas keputusan ketua kelompok. Ini pengecualian dari aturan lead tidak menulis kode peran lain. Commit-nya memakai pesan yang menyebut pengecualian ini | Perubahan kecil dan sudah diaudit. Riwayat commit harus jujur tentang siapa yang menulis. DCE tetap pemilik berkas dan meninjau hasilnya |
| D20 | Di branch `docs/keputusan-ulang` Project Lead memegang semua keputusan dan boleh menulis berkas peran lain, tanpa menunggu pemiliknya. Dipakai pada hari 1 untuk `common/spark.py` dan `delta/uji_lingkungan.py` (Storage Engineer B belum melapor) serta `benchmark/cek_roundtrip.py` dan `tests/test_roundtrip.py` (Performance Analyst). Pemilik tetap meninjau hasilnya. Ini pengecualian dari D12 dan memperluas pola D19 | Storage Engineer B belum memberi kabar dan pembanding perlu diperketat sebelum hari 3. Riwayat commit harus menyebut siapa yang menulis |
| D21 | Pembanding `benchmark/cek_roundtrip.py` ditambah pemeriksaan 0 (struktur berkas dan header 31 kolom asli) di depan tujuh pemeriksaan kontrak. Argumen baru `--multiline-diharapkan` (bawaan 7) dan `--laporan` (bawaan `docs/bukti/roundtrip_<nama>.md`). Baris kosong, jumlah kolom salah, dan header antar-part yang berbeda menjadi GAGAL. `tests/test_roundtrip.py` ditulis ulang dan tidak lagi menulis ke `docs/bukti/`. Rincian di `kontrak-roundtrip.md` | Kerangka hari 1 meloloskan ekspor yang kehilangan kolom `event_time`, membawa kolom `tahun`, atau berisi baris kosong di akhir (diuji dengan CSV sumber yang dirusak). Satu record valid tidak pernah berupa baris kosong karena record kosong tetap memuat 30 koma. Uji lama juga menulis tiga laporan ke `docs/bukti/` setiap dijalankan. Versi baru gagal pada ketiga kerusakan itu dan 34 uji di `tests/` lulus |
| D22 | Pemuat Redis menghapus `glc:current` bersama kunci `glc:v0:*` di awal muat ulang, dan menulisnya paling akhir. Prototipe hari 2 yang bersumber Parquet tidak menulis `glc:current` sama sekali. Penanda itu ditulis hanya oleh pemuat final (hari 3) yang membaca Delta `versionAsOf 0` | `glc:current` berarti versi Delta yang aktif. Kalau muat ulang gagal di tengah jalan, penanda lama (`0`) tetap ada dan menunjuk data setengah jadi seolah-olah lengkap. Sumber prototipe adalah Parquet, jadi menulis `0` berarti mengaku bersumber Delta. Kalimat kontrak-teknis bagian 5 disesuaikan, pemuat final cukup mengikutinya |
| D23 | Nama kunci Redis di UTS adalah `glc:v0:event:{event_id}`, `glc:v0:z:fatality`, dan `glc:current`, dengan semua kolom asli yang tidak kosong. Tabel 9 di Rancangan (`glc:v{n}:ev:`, `top:fatal`, kunci per negara, `recent`, hanya kolom ringkas) berlaku di UAS | Rencana UTS Baru hari 2 menetapkan nama untuk UTS. UTS hanya punya satu versi (v0) dan ekspor Redis harus bisa dibandingkan baris demi baris (D5), jadi nama dengan nomor versi dan kolom ringkas belum dipakai |
| D24 | Setiap layanan Docker (`namenode`, `datanode`, `redis`, `spark`) dibatasi 4 GB RAM dan 2 CPU lewat `mem_limit` dan `cpus` di `docker-compose.yml`. Nilainya sama untuk semua layanan dan bisa diubah lewat `BATAS_RAM` dan `BATAS_CPU`. Nilai untuk pengujian resmi ditetapkan ulang di UAS bersama spesifikasi mesin | Pembagian Peran 3.1 dan Rancangan bagian 7 mensyaratkan batas yang sama untuk semua storage supaya perbandingan adil. Seluruh alur UTS dijalankan ulang dengan batas ini dan tetap lulus (`docs/bukti/uji_batas_sumber_daya.log`) |

## Selisih yang ditemukan saat uji baca balik

| Tanggal | Storage | Selisih | Penyebab | Tindakan | Memakai pengabaian CRLF |
|---|---|---|---|---|---|
| 1 Nov 2026 | Delta | Tidak ada. `cek_roundtrip.py` LULUS pemeriksaan 0 sampai 7 dan `hash_acuan.py periksa` mencocokkan 11.033 record dengan 7 dari 7 record multiline utuh | Tidak ada | Tidak ada. Bukti `docs/bukti/roundtrip_delta.md` (Storage Engineer B, 30 Okt) dan `docs/bukti/periksa_hash_acuan.log` | Tidak |
| 1 Nov 2026 | Redis | Tidak ada. `cek_roundtrip.py` LULUS pemeriksaan 0 sampai 7 dan `hash_acuan.py periksa` mencocokkan 11.033 record dengan 7 dari 7 record multiline utuh | Tidak ada | Tidak ada. Bukti `docs/bukti/roundtrip_redis.md`, `docs/bukti/ekspor_redis.log`, dan `docs/bukti/periksa_hash_acuan.log` | Tidak |
| 1 Nov 2026 | Parquet | Tidak ada. `cek_roundtrip.py` LULUS pemeriksaan 0 sampai 7 dan `hash_acuan.py periksa` mencocokkan 11.033 record dengan 7 dari 7 record multiline utuh | Tidak ada | Tidak ada. Bukti `docs/bukti/roundtrip_parquet.md` (Performance Analyst), `docs/bukti/baca_keluar_parquet.log`, dan `docs/bukti/periksa_hash_acuan.log` bagian 4 | Tidak |

## Penelusuran selisih round-trip (hari 4)

Dicatat Project Lead untuk tugas Data Collection Engineer hari 4 (D20). Alatnya `scripts/telusur_ekspor.py`, bukti `docs/bukti/telusur_ekspor.log`.

| Tanggal | Pertanyaan | Temuan | Tindakan | Bukti |
|---|---|---|---|---|
| 1 Nov 2026 | Apakah ada selisih hari 3 yang berkaitan dengan data (hash acuan, 7 record multiline, nilai kosong) | Tidak ada pada ketiga storage. 11.033 hash cocok, 7 dari 7 record multiline utuh, jumlah nilai kosong 31 kolom identik (pemeriksaan 7) | Tidak ada | `docs/bukti/roundtrip_delta.md`, `roundtrip_parquet.md`, `roundtrip_redis.md`, `docs/bukti/periksa_hash_acuan.log` |
| 1 Nov 2026 | SHA-256 berkas ekspor berbeda dari CSV sumber padahal ukuran sama (8.479.717 byte) | Hanya urutan record yang berbeda. Himpunan byte dan himpunan baris fisik sama persis, jadi kutip, koma, akhir baris, dan isi sel tidak berubah. Delta dan Parquet mengelompokkan record per partisi tahun (21 kelompok), Redis mengurutkan menurut `event_id`. Ekspor Delta dan Parquet identik byte (SHA-256 `47a00582...`), dan tetap sama sesudah Delta dimuat ulang dua kali. Ekspor Redis tetap `fa48dba3...` sesudah dua kali muat ulang | Bukan selisih isi, jadi pengabaian CRLF tidak dipakai (D10). Tidak ada tindakan | `docs/bukti/telusur_ekspor.log` bagian 1 sampai 3 |
| 1 Nov 2026 | Apakah alat penelusuran bisa gagal | Ya. Satu sel diubah dan akhir baris CRLF sama-sama dinyatakan berbeda (kode keluar 1) | Tidak ada | `telusur_ekspor.log` bagian 4, `tests/test_telusur_ekspor.py` |
| 1 Nov 2026 | Koreksi catatan hari 3 yang menyebut ekspor Redis berbeda pada "penulisan kutip" | Salah. Penulisan kutip tidak berbeda, hanya urutan record. Klaim itu ditulis tanpa diperiksa pada tingkat byte | `docs/progres/hari-3.md` dikoreksi | `telusur_ekspor.log` bagian 1 |
| 1 Nov 2026 | Cacat jalur kode Delta (bukan selisih data): `delta/muat_raw.py --muat-ulang` menghapus tabel sebelum memeriksa CSV mentah | Dengan CSV mentah hilang, versi lama menghapus tabel lalu gagal | `delta/muat_raw.py` kini memeriksa CSV lebih dulu dan berhenti dengan kode 1 | `docs/bukti/muat_ulang_delta_hari4.log` bagian 3 dan 6 |

## Perubahan kontrak

| Tanggal | Bagian | Perubahan | Alasan | Disetujui oleh |
|---|---|---|---|---|
| 30 Okt 2026 | `kontrak-roundtrip.md` | Tambah pemeriksaan 0, argumen `--multiline-diharapkan`, dan aturan baris kosong. Lihat D21 | Kode dan kontrak harus sama | Project Lead |
| 31 Okt 2026 | `kontrak-teknis.md` bagian 5 | Muat ulang Redis juga menghapus `glc:current` di awal. Lihat D22 | Penanda tidak boleh menunjuk data setengah jadi | Project Lead |
| 1 Nov 2026 | `kontrak-teknis.md` bagian 5 | Nama kunci UTS dicatat berbeda dari Tabel 9 Rancangan. Lihat D23 | Perbedaan sudah ada sejak hari 2 dan belum tercatat | Project Lead |
| 1 Nov 2026 | `kontrak-teknis.md` bagian 2 | Semua layanan dibatasi 4 GB RAM dan 2 CPU. Lihat D24 | Syarat dari Pembagian Peran 3.1 dan Rancangan bagian 7 | Project Lead |
