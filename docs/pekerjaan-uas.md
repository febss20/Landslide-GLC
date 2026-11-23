# Pekerjaan UAS

Revisi 20 November 2026 mengikuti D28 sampai D33. Acuan implementasi repo adalah `docs/rencana-implementasi-uas.md`. Penyesuaian terbaru dari materi dan transkrip 19 November ada di `docs/rencana-penyesuaian-uas-19-11-2026.md`. GDocs dan slide belum disinkronkan atas arahan Project Lead. Tidak satu pun pekerjaan di bawah ini dikerjakan di repositori pada tahap UTS.

## Lingkup

UTS membahas bagaimana data disimpan (D27). UAS melanjutkan alur big data pada data yang sama (D28):

| Tahap UAS | Isi | Keluaran |
|---|---|---|
| Pre-processing | Cleaning per kolom, generator S2 sampai S4, revisi R1 sampai R5, Delta v1 sampai v5 | Data bersih S1 sampai S4, Delta v0 sampai v5, Parquet setara v5, `docs/hasil-revisi.md` |
| Pemrosesan batch | Agregasi Spark pada Delta v0 dan v5, baris asli saja | Tabel agregat Delta di `/glc/agregat` (D30) dan CSV di `results/analitik/` |
| Analitik | Deskriptif (A1 sampai A5) dan diagnostik (B1 sampai B4), tanpa prediktif dan tanpa ML | Tabel dan grafik di laporan dan dashboard |
| Visualisasi | Dashboard Streamlit berfilter yang membaca Redis, grafik statis dari tabel agregat yang sama | Dashboard di port 8501 (D30), grafik laporan |
| Benchmark | Uji inti dan cadangan pada S1 sampai S4 | Berkas di `results/` |

Seluruh pemrosesan berjalan sebagai batch. Katalog GLC statis dengan kejadian terakhir 28 September 2017 dan perubahannya datang per putaran revisi, jadi stream, Lambda, dan Kappa tidak diperlukan. Uji resmi memakai satu DataNode. Profil compose tiga DataNode hanya opsi demo setelah G1.

## Alur pemrosesan

| No | Tahap | Masukan | Keluaran | Peran |
|---|---|---|---|---|
| 1 | Cleaning | CSV mentah di `/glc/raw`, dibaca lewat `baca_csv` yang sama dengan UTS | Data bersih S1 | Data Collection Engineer |
| 2 | Generator volume | Data bersih S1, salin k kali (k 1 sampai 99), `event_id` asli + k x 1.000.000, kolom `is_synthetic` dan `source_event_id` (D16) | S2, S3, S4 | Data Collection Engineer, Storage Engineer B |
| 3 | Muat v0 | S1 sampai S4, partisi tahun | Delta v0 dan Parquet per skenario | Storage Engineer B, Performance Analyst |
| 4 | Revisi R1 sampai R5 | Delta v0 dan Parquet. MERGE di Delta, tulis ulang partisi di Parquet (Rancangan Tabel 6) | Delta v1 sampai v5, Parquet setara v5 | Data Collection Engineer (skrip), Storage Engineer B (eksekusi) |
| 5 | Agregasi | Delta v0 dan v5, baris asli saja | Tabel agregat untuk A1 sampai B4 | Performance Analyst |
| 6 | Muat Redis | Delta v5 dan tabel agregat v0 dan v5 | Kunci `glc:v0:*` dan `glc:v5:*`, lalu `glc:current` dipindah | Storage Engineer A |
| 7 | Dashboard | Redis | Streamlit dengan filter | Storage Engineer A, Performance Analyst |

Aturan cleaning per kolom ada di Tabel 4 tab Rencana dan Progres UAS. Ringkasnya, `event_date` diubah ke timestamp dari pola `MM/dd/yyyy hh:mm:ss a` dan diturunkan `tahun` serta `bulan`, `fatality_count` dan `injury_count` menjadi int dengan nilai kosong tetap null, `latitude` dan `longitude` menjadi double. Nilai kosong di `country_name` dan nilai `test` di `event_import_source` hanya diubah lewat R1 dan R2. Setelah cleaning, pemeriksaan jumlah record dan himpunan `event_id` dari pembanding round-trip UTS dipakai ulang.

## Analitik

Analitik dihitung pada data asli (S1, atau baris dengan `is_synthetic` bernilai false). S2 sampai S4 dipakai untuk waktu proses, bukan untuk kesimpulan.

| Kode | Jenis | Pertanyaan | Versi |
|---|---|---|---|
| A1 | Deskriptif | Tren jumlah kejadian dan korban jiwa per tahun dan kategori (Q4) | v0 dan v5 |
| A2 | Deskriptif | Bulan dengan kejadian terbanyak, keseluruhan dan per negara | v5 |
| A3 | Deskriptif | Negara dengan kejadian dan korban jiwa terbanyak (Q3) | v5 |
| A4 | Deskriptif | Kejadian paling mematikan, global dan per negara (Q2) | v5 |
| A5 | Deskriptif | Komposisi pemicu dan ukuran longsor | v5 |
| B1 | Diagnostik | Pemicu dan kategori yang paling mematikan per kejadian, hanya baris dengan `fatality_count` terisi | v5 |
| B2 | Diagnostik | Kenaikan kejadian per tahun mengikuti bertambahnya sumber berita atau tidak, 2007 sampai 2017 | v5 |
| B3 | Diagnostik | Besar perubahan kesimpulan setelah perbaikan data, lewat time travel | v0 dibanding v5 |
| B4 | Diagnostik | Tingkat kepercayaan lokasi (`location_accuracy`) per negara | v5 |

R3 sampai R5 disimulasikan, jadi B3 menunjukkan cara mengukur kepekaan terhadap perbaikan, bukan besaran perbaikan yang nyata. Hanya R1 dan R2 yang memakai masalah data nyata.

## Dashboard dan kunci Redis

Dashboard berjalan sebagai kontainer kelima di jaringan `glc-uts_default` dan hanya membaca Redis lewat redis-py. Redis dipakai bergantian: diisi per skenario S1 sampai S4 untuk benchmark Q1 sampai Q3, lalu diisi ulang dengan S1 v0 dan v5 untuk dashboard. Dashboard tidak dijalankan selama benchmark.

Kunci UAS mengikuti Tabel 9 Rancangan (D23): `glc:current`, `glc:v{n}:ev:{event_id}`, `glc:v{n}:top:fatal`, `glc:v{n}:top:fatal:{kode negara}`, `glc:v{n}:country:{kode negara}`, dan `glc:v{n}:recent:{kode negara}`. Kunci baru untuk analitik:

| Kunci | Tipe | Isi | Dipakai oleh |
|---|---|---|---|
| `glc:v{n}:kubus` | HASH | Field gabungan tahun, bulan, negara, kategori, dan pemicu. Nilai jumlah kejadian, total korban, jumlah baris berkorban, dan jumlah baris dengan korban terisi. Pada S1 ada 4.341 kombinasi | A1, A2, A5, B1 |
| `glc:v{n}:sumber:tahun` | HASH | Jumlah `source_name` berbeda per tahun | B2 |
| `glc:v{n}:akurasi` | HASH | Field gabungan negara dan `location_accuracy`, nilai jumlah kejadian. Pada S1 ada 569 kombinasi | B4 |
| `glc:selisih:v0:v5` | HASH | Ringkasan selisih v0 dan v5 | B3 |

| Halaman | Isi | Filter |
|---|---|---|
| Ringkasan | Angka utama, A1, A5, pencarian satu kejadian (Q1) | Tahun, kategori, pemicu, versi data |
| Negara | A3, A4, Q2, Q3 | Negara, tahun |
| Pola dan keterkaitan | A2, B1, B4 | Negara, kategori |
| Pelaporan | B2 | Rentang tahun |
| Versi data | B3 | Ukuran pembanding (negara, pemicu, korban) |

## Benchmark

| Kode | Uji | Skenario | Storage | Berkas hasil | Status |
|---|---|---|---|---|---|
| L1 | Waktu muat dan throughput tulis | S1 sampai S4 | Delta, Parquet, Redis | `results/load.csv` | Inti |
| Q4 | Agregasi per tahun dan kategori, v0 dan v5 | S1 sampai S4 | Delta, Parquet | `results/q4.csv` | Inti |
| Q1 sampai Q3 | Lookup, top-N, ringkasan negara | S1 sampai S4 | Redis, Delta, Parquet | `results/q1_q3.csv` | Inti |
| U1 | Ukuran disk dan memori Redis | S1 sampai S4 | Delta, Parquet, Redis | `results/ukuran.csv` | Inti |
| Q5 | Koreksi R1 sampai R5, tersebar dan terkumpul | S2 sampai S4, S1 pembanding | Delta, Parquet | `results/q5.csv` | Inti |
| Q6 | Time travel dan selisih versi | S2 sampai S4 | Delta, Parquet (salinan manual) | `results/q6.csv` | Inti |
| M1 | CPU dan RAM selama uji (dulu R1) | Semua | Semua | `results/docker_stats/` | Inti |
| G1 | Gagal tulis | S2 | Delta, Parquet | `results/gagal_tulis.md` | Cadangan 1 |
| P1 | Pemulihan Redis | S1 sampai S4 | Redis | `results/pemulihan.csv` | Cadangan 2 |
| K1 | Konkurensi 1, 10, dan 50 klien | S4 | Redis, Delta, Parquet | `results/konkurensi.csv` | Cadangan 3 |

Satu pemanasan lalu 10 pengulangan per query, dilaporkan sebagai p50 dan p95. Batas CPU dan RAM sama untuk semua layanan (D24). Spesifikasi mesin dicatat di `docs/mesin.md`. Cadangan dikerjakan berurutan setelah semua uji inti punya berkas hasil, dan yang tidak sempat ditulis sebagai keterbatasan. H5 dinilai di S4 dari L1 (muat Redis dari Delta) dan U1. Kriteria H1 sampai H5 ada di Tabel 9 tab Rencana dan Progres UAS.

## Tugas per peran

Paket dokumentasi disiapkan untuk 30 November 2026 (D33), kandidat dibekukan 28 November dan diperiksa 29 November. Tanggal presentasi mengikuti koordinasi PJ, bukan ditetapkan dari dokumen ini. Jadwal pemulihan pekerjaan tersisa ada di bagian 6 rencana implementasi. Tanggal awal minggu 1 di bawah adalah riwayat rencana, bukan klaim pelaksanaan.

| Minggu | Peran | Tugas |
|---|---|---|
| 1 (16 sampai 22 Nov) | Project Lead dan QA | Tutup sisa UTS, isi `docs/mesin.md`, pantau ruang disk |
| 1 | Data Collection Engineer | Skrip cleaning dan generator S2 sampai S4, verifikasi jumlah baris dan `event_id` |
| 1 | Storage Engineer A | Loader kunci UAS, muat Redis S4 lebih dulu untuk mengukur memori, pencatat M1 |
| 1 | Storage Engineer B | Muat v0 S1 sampai S4 ke Delta, L1 dan U1 bagian Delta |
| 1 | Performance Analyst | Muat v0 S1 sampai S4 ke Parquet, Q4 pada v0, kerangka dashboard dari S1 v0 |
| 2 (23 sampai 29 Nov) | Project Lead dan QA | Paket dokumentasi, lifecycle, sumber angka, kandidat 28 November dan pemeriksaan 29 November. GDocs dan slide masih ditunda |
| 2 | Data Collection Engineer | Skrip R1 sampai R5, validasi baris terkena, B2 dan B4 |
| 2 | Storage Engineer A | Q1 sampai Q3 di Redis S1 sampai S4, muat ulang Redis S1 v0 dan v5, halaman Negara dan Versi data |
| 2 | Storage Engineer B | R1 sampai R5 (MERGE) pada S1 sampai S4, Q5, Q6, B3 |
| 2 | Performance Analyst | Tulis ulang partisi Parquet per putaran, Q4 pada v5, Q1 sampai Q3 di Delta dan Parquet, grafik A1 sampai B4 |
| 3 (30 Nov sampai 6 Des) | Project Lead dan QA | Kumpulkan paket 30 November, presentasi sesuai jadwal kelas, simpan revisi terpisah |
| 3 | Data Collection Engineer | Revisi bagian dataset dan keterbatasan setelah paket pengumpulan tersedia |
| 3 | Storage Engineer A | Cadangan P1 setelah G1, bagian laporan Redis dan dashboard |
| 3 | Storage Engineer B | Cadangan G1, bagian laporan Delta dan baseline |
| 3 | Performance Analyst | Revisi penilaian H1 sampai H5 bila ada hasil tambahan, cadangan K1 bila waktu cukup. Penilaian kandidat paket dibuat 28 November |
| 4 (7 sampai 13 Des) | Project Lead dan QA | Revisi pascapengumpulan, penutupan dan tag `uas-final` hanya setelah syarat terpenuhi dan diizinkan |
| 4 | Data Collection Engineer | Periksa ulang angka laporan terhadap `results/` |
| 4 | Storage Engineer A | Opsional, demo profil tiga DataNode setelah G1 |
| 4 | Storage Engineer B | Sisa cadangan |
| 4 | Performance Analyst | Grafik final dan lampiran penelusuran angka |

## Sisa UTS yang ditutup lebih dulu

Tabel di bawah mempertahankan jejak rencana lama. Perubahan media eksternal ditunda sesuai arahan terbaru, bukan dianggap sudah diverifikasi dalam pelaksanaan D33.

| Pekerjaan | Tindakan | Peran dan target |
|---|---|---|
| Gate 1 | Selesai 13 November 2026. README dijalankan dari clone baru `main` di komputer Project Lead (D29), log di `docs/bukti/uji_gate1_clone_baru.log` | Project Lead dan QA |
| Tag `uts-siap-uji` | Dipasang pada komit `main` yang memuat bukti gate 1 | Project Lead dan QA |
| Gambar 1 dan 4 di tab Laporan Progres UTS | Diganti dengan gambar yang sudah dirapikan | Project Lead dan QA, 18 November 2026 |
| D27 dan D28 | Ditinjau lalu di-commit | Project Lead dan QA, 16 November 2026 |

## Kriteria tambahan D33

1. Bukti Spark pada T5 atau Q4 menunjukkan rencana dan eksekusi nyata, task, stage, partisi, konfigurasi dan hasil. Testbed tetap satu host dengan Spark lokal.
2. A1 sampai B4 dilengkapi pertanyaan, metode, cakupan, sumber angka, interpretasi, keterbatasan, dan pemanfaatan pada `docs/analisis-uas.md`.
3. B1 menyebut jumlah kosong dan penyebut terisi. B3 tidak menganggap simulasi revisi sebagai koreksi faktual NASA. Median dan scatter plot tambahan ditunda sesuai rekomendasi UJ07.
4. Dashboard menampilkan versi, filter, jumlah observasi, keterangan baris asli, dan sifat hasil batch. Label versi yang tidak cocok dengan sumber harus ditolak dalam uji.
5. Sembilan tahap lifecycle, 5V, pemanfaatan dan tata kelola ditelusuri pada `docs/lifecycle-uas.md`.
6. Laporan utama disiapkan maksimal 10 halaman termasuk cover, presentasi inti 10 menit termasuk video. Ini persiapan konservatif, bukan penetapan aturan kelas yang bertentangan. X01 sampai X05 tetap tercatat.
7. `docs/paket-pengumpulan-uas.md` memisahkan kesiapan paket dari penutupan implementasi. DOC01 sampai DOC06 akan diterapkan bersama kartu V. Saat ini pemeriksa baru menyediakan C01.
8. S1 sampai S4, matriks inti dan ambang H1 sampai H5 tetap. T0 sampai T2 tidak perlu diulang akibat D33. Tugas 4 Materi 12 dipantau terpisah dari proyek tanpa ML.
