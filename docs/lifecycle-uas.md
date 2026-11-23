# Lifecycle, pemanfaatan, dan tata kelola UAS

Dasar: D33, materi 9 sampai 13 dan transkrip 19 November 2026. Diperbarui pada 21 November 2026 setelah seluruh kartu inti implementasi (T0 sampai T7, M1, L1, U1, Q1 sampai Q6, A1 sampai B4, D1 sampai D5, H, serta P02 sampai P04) memiliki bukti di repositori. Angka hasil diperbarui pada 23 November 2026 dari pengukuran ulang README di lingkungan `UAS_ROOT=/glc/uas_demo`, `AGREGAT_ROOT=/glc/agregat_demo`, dan `REDIS_DB_UAS=3` (rincian di `docs/bukti/uas/catatan-hasil-resmi.md`). Dokumen ini memetakan sembilan tahap lifecycle, 5V, tiga skenario pemanfaatan aktual, serta tata kelola dan batas klaim.

## 1. Kasus dan ukuran keberhasilan

Peneliti perlu mengetahui versi katalog yang dipakai dan menelusuri dampak perubahan isi. Pengguna dashboard perlu membaca ringkasan kejadian tercatat tanpa memindai seluruh tabel pada setiap interaksi. Proyek menguji penyimpanan versi pada Delta, baseline Parquet, dan penyajian ringkasan melalui Redis.

| Kebutuhan | Ukuran yang dapat diperiksa | Batas |
|---|---|---|
| Hasil dapat dipercaya | Kecocokan agregat dengan pemeriksa independen (`analitik/cek_agregat.py`) dan antar-storage (`T3b`, `T3c`, `T4c`, `Q1` sampai `Q6`, `T5`) | Bukan bukti bahwa semua laporan kejadian di katalog sudah benar |
| Perubahan dapat ditelusuri | Versi Delta v0 sampai v5, baris revisi (`docs/hasil-revisi.md`), aturan T4a, dan selisih agregat B3 (`results/analitik/b3.csv`) dapat dicocokkan | R1 berupa inferensi berbasis jarak paling jauh 100 km, R3 sampai R5 berupa simulasi |
| Respons dan biaya storage dapat dibandingkan | H1 sampai H5 pada `results/hipotesis.md` dan `results/ringkasan.csv` menurut hasil benchmark yang sah | Ambang bagian 5 tidak diubah setelah melihat hasil |
| Ringkasan dapat digunakan | Skenario pengguna, filter, detail, dan versi di D1 sampai D5 menghasilkan angka yang sama dengan agregat (`docs/bukti/uas/D2_D5_dashboard.log`) | Belum ada studi pengguna atau bukti penghematan waktu pengguna |

## 2. Jejak sembilan tahap

| Tahap | Pelaksanaan dan bukti | Status saat ini | Syarat penyelesaian |
|---|---|---|---|
| Evaluasi kasus bisnis | Kebutuhan dan ukuran pada bagian 1, kontrak H1 sampai H5 di `docs/rencana-implementasi-uas.md`, penilaian hasil di `results/hipotesis.md` | Terbukti di repo (H4 dan H5 Didukung, H1, H2, dan H3 Tidak didukung) | Tinjauan manusia DOC05 pada kecocokan kesimpulan laporan |
| Identifikasi data | `docs/data.md`, `docs/profil-data.md`, `docs/angka-acuan.md` | Sumber dan profil tercatat | Verifikasi ulang ketentuan penggunaan sumber oleh DCE |
| Akuisisi dan penyaringan | Raw CSV, checksum di `docs/data.md`, persistensi HDFS di `docs/bukti/uas/T0_persistensi.log`, penyalinan `T3a_semua.log` | Bukti tersimpan tersedia | Tidak menyebut pengambilan data baru karena memakai snapshot berkas lama |
| Ekstraksi | `common/baca_csv.py`, `docs/bukti/uas/T1_s1.log`, `T3b_s1.log` sampai `T3c_s4.log` | Bukti T1, T3b, T3c lulus (parser multiline terjaga, `exceptAll = 0/0`) | Terpenuhi pada repo |
| Validasi dan pembersihan | T1 (`T1_pengujian.log`), generator T2 (`T2_s4.log`, `T2_negatif.log`), revisi T4a sampai T4c (`docs/hasil-revisi.md`, `T4a_*.log`, `T4b_*.log`, `T4c_*.log`, `Q5_periksa.log`) | Terbukti lengkap untuk v0 dan R1 sampai R5 tanpa menimpa v0 | Terpenuhi pada repo |
| Agregasi dan representasi | `analitik/agregat.py`, `analitik/cek_agregat.py`, `results/analitik/*.csv`, `docs/bukti/uas/T5_cek_semua.log`, bukti eksekusi paralel P02 (`docs/bukti/uas/pemrosesan_spark.log` dan `docs/bukti/uas/pemrosesan/`), serta `redis/muat_uas.py` (`T6_s*_v0.log`, `T6_s*_v5.log`) | Terbukti lengkap untuk v0 dan v5 (cocok pemeriksa independen CSV mentah dan Delta == Parquet pada 10 tabel) | Tinjauan manusia DOC02 pada rencana fisik dan bukti task Spark |
| Analisis | `docs/analisis-uas.md` (9 entri A1 sampai B4 v0/v5), `results/ringkasan.csv`, `results/hipotesis.md`, `docs/bukti/uas/H_ringkas.log`, `H_hipotesis.log`, `L1_rekap.log`, `U1_akhir_periksa.log`, `Q13_periksa.log`, `Q4_periksa_semua.log`, `Q6_periksa.log` | Seluruh 9 entri analitik dan 5 hipotesis terisi dengan angka dan batas kesimpulan | Tinjauan manusia DOC03 pada kebenaran makna narasi |
| Visualisasi | 9 grafik PNG (`results/analitik/grafik/a1.png` sampai `b4.png`) dan 5 halaman Streamlit (`dashboard/halaman/{ringkasan,negara,pola,pelaporan,versi}.py`, `docs/bukti/uas/D2_D5_dashboard.log`) | 18 uji AppTest v0/v5 dan DOC04 serta uji gagal D2 lulus, hanya-baca Redis (C71) lulus | Tangkapan layar visual dan tinjauan teks DOC04 oleh manusia |
| Pemanfaatan hasil | Tiga skenario pemanfaatan aktual pada bagian 4 yang merujuk langsung ke `b3.csv`, `a1.csv`, `b2.csv`, `ringkasan.csv`, `hipotesis.md`, dan dashboard D1 sampai D5 | Didokumentasikan dengan masukan, keluaran aktual, dan batas kesimpulan | Demonstrasi pada presentasi dan tinjauan manusia DOC05 |

## 3. Analisis 5V

| Aspek | Ciri proyek | Batas klaim |
|---|---|---|
| Volume | S1 memakai 11.033 record (6,06 MB CSV), S4 hasil generator berisi 1.103.300 record (610,60 MB CSV). Bukti `T1_s1.log`, `T2_s4.log`, `U1_akhir_periksa.log` | Pembesaran sintetis S2 sampai S4 hanya untuk menguji beban storage, bukan penemuan kejadian longsor baru |
| Velocity | Masukan berupa snapshot CSV dan lima putaran revisi batch R1 sampai R5 | Tidak ada pengukuran aliran kejadian realtime atau ingest streaming. Respons sub-milidetik Redis menyajikan hasil batch |
| Variety | CSV tabular memuat tanggal UTC, koordinat, kategori, pemicu, angka korban, dan 7 record teks multiline | Ragam nilai dalam CSV bukan bukti telah mengolah banyak sumber multimedia atau data tidak terstruktur berskala besar |
| Veracity | Nilai kosong korban (1.385 baris v0), ketelitian lokasi B4, cakupan pelaporan B2, dan perubahan isi R1 sampai R5 ditelusuri eksplisit | Inferensi negara R1 bukan label negara terverifikasi lapangan. Nilai kosong dibedakan dari nol di seluruh analitik dan dashboard |
| Value | Menelusuri dampak revisi v0 ke v5, membaca tren bersama cakupan sumber, serta membandingkan trade-off storage Delta, Parquet, dan Redis | Manfaat operasional, penghematan waktu pengguna, dan akurasi peringatan dini tidak diuji |

## 4. Skenario pemanfaatan dengan hasil aktual

Setiap skenario berikut memiliki masukan nyata, keluaran aktual yang dapat ditelusuri, sumber berkas, dan batas kesimpulan:

### Skenario 1. Peneliti menelusuri dampak revisi katalog dari v0 ke v5

- **Masukan:** Pilihan versi `v0` dibanding `v5` pada halaman D5 (`dashboard/halaman/versi.py`) dan tabel B3 (`results/analitik/b3.csv`), disertai daftar perubahan per putaran di `docs/hasil-revisi.md`.
- **Keluaran aktual:** Total baris tetap `11.033`, sebanyak `3.056` baris unik berubah pada gabungan R1 sampai R5. Jumlah baris tanpa kode negara (`XX`) turun dari `1.562` menjadi `54` (`-1.508` oleh R1), penanda `test` turun dari `90` menjadi `0` (`-90` oleh R2), akurasi `exact` naik dari `1.386` menjadi `1.484` (`+98` oleh R3), total korban tercatat naik dari `31.061` menjadi `31.551` (`+490` oleh R4), dan pemicu `unknown` naik dari `1.691` menjadi `2.482` (`+791` oleh R5). Pada `Q6`, Delta membaca selisih v2 ke v5 (`selisih_korban = 490`, `baris_berubah = 1.697` di S1) tanpa persiapan tambahan (`persiapan_byte` kosong), sedangkan Parquet memerlukan salinan penuh r2 (`rasio = 1,000000`).
- **Sumber hasil:** `results/analitik/b3.csv`, `results/q6.csv`, `docs/hasil-revisi.md`, `docs/bukti/uas/D2_D5_dashboard.log`.
- **Batas kesimpulan:** Penurunan `1.508` negara kosong adalah hasil inferensi spasial berjarak paling jauh `100 km` (masih memiliki ketidakpastian di perbatasan dan menyisakan `54` baris kosong). Perubahan R3 sampai R5 adalah simulasi deterministik, bukan koreksi lapangan, dan perbandingan v0 dibanding v5 bukan A/B testing pengguna.

### Skenario 2. Pengguna membaca tren kejadian tercatat bersama cakupan sumber berita

- **Masukan:** Halaman D1 (`Ringkasan`) dan D4 (`Pelaporan`) pada rentang tahun `2007` sampai `2017`, bersama tabel A1 (`results/analitik/a1.csv`) dan B2 (`results/analitik/b2.csv`).
- **Keluaran aktual:** Rentang `2007` sampai `2017` memuat `10.988` kejadian (dari total `11.033` baris asli S1). Jumlah kejadian dan jumlah sumber pelaporan berbeda bergerak beriringan: `2007` mencatat `412` kejadian dari `230` sumber, `2010` mencatat `1.536` kejadian dari `605` sumber, dan `2017` mencatat `1.255` kejadian dari `700` sumber. Di luar `2007` sampai `2017`, kolom sumber tampil sebagai kosong (bukan nol).
- **Sumber hasil:** `results/analitik/a1.csv`, `results/analitik/b2.csv`, `docs/analisis-uas.md` (entri A1 dan B2), `docs/bukti/uas/D2_D5_dashboard.log`.
- **Batas kesimpulan:** Lonjakan pada 2010 atau kenaikan sumber hingga 2017 mencerminkan pertumbuhan cakupan pelaporan katalog, bukan bukti langsung kenaikan kejadian longsor fisik di alam atau klaim sebab-akibat.

### Skenario 3. Pengembang memilih pola penyimpanan berdasarkan bukti benchmark H1 sampai H5

- **Masukan:** Hasil ringkasan latensi (`results/ringkasan.csv`), penilaian hipotesis (`results/hipotesis.md`), waktu muat (`results/load.csv`), biaya revisi (`results/q5.csv`), time travel (`results/q6.csv`), dan ukuran (`results/ukuran.csv`).
- **Keluaran aktual:**
  - **Lapisan penyajian (Redis):** H1 **Tidak didukung**. p50 hangat Redis `0,151` sampai `0,390` ms jauh di bawah Delta `354,44` sampai `755,88` ms dan Parquet `200,41` sampai `409,69` ms di S1 sampai S4, tetapi rasio Spark/Redis hanya naik dari S1 ke S4 pada 5 dari 8 pasangan query dan storage. Rasio turun pada Q2n Delta, Q2n Parquet, dan Q3 Delta. Keunggulan latensi Redis tetap berlaku, sedangkan klaim bahwa keunggulan itu membesar seiring skala tidak terbukti. H5 **Didukung** (muat ulang S4 v5 median `40,151` detik `<= 600` detik dan `used_memory = 719,50` MB `< 1.000` MB).
  - **Lapisan analitik dan versi (Delta dibanding Parquet):** H4 **Didukung** (Delta melakukan time travel v2 ke v5 tanpa salinan manual, sedangkan Parquet butuh salinan penuh tahap r2). Namun H2 **Tidak didukung** (p50 Q4 hangat Delta `12,80%` sampai `81,68%` lebih tinggi dari Parquet karena overhead pembacaan log transaksi pada scan ~400 ms) dan H3 **Tidak didukung** (pada varian terkumpul `tahun=2010`, Parquet juga hanya menulis ulang satu partisi terdampak yang berisi satu berkas sehingga rasio `file_ditambah` bernilai `1,000`, melebihi ambang `0,5`, sementara ukuran Delta r5 tetap lebih besar 5,16 sampai 5,25 kali Parquet karena menyimpan file versi lama tanpa VACUUM).
- **Sumber hasil:** `results/ringkasan.csv`, `results/hipotesis.md`, `results/load.csv`, `results/q5.csv`, `results/q6.csv`, `results/ukuran.csv`.
- **Batas kesimpulan:** Rekomendasi berlaku untuk testbed satu host Docker dengan Spark lokal (`local[*]`) dan batas seragam 4 GB RAM serta 2 CPU per layanan (D24). Uji cadangan G1 (kegagalan tulis), P1 (pemulihan Redis), dan K1 (konkurensi 1, 10, dan 50 klien) sudah dijalankan dan dicatat terpisah dari ambang H1 sampai H5 (`results/gagal_tulis.md`, `results/pemulihan.csv`, `results/konkurensi.csv`). Hasilnya hanya berlaku untuk satu host, satu DataNode, dan klien Python dalam satu proses, sehingga ketahanan dan konkurensi pada klaster produksi tidak diklaim.

## 5. Sumber, provenance, dan tata kelola

Sumber dataset dan sitasi dicatat di `docs/data.md`. Ketentuan penggunaan pada sumber daring belum diverifikasi ulang dalam pelaksanaan D33. Dokumen ini tidak menyatakan bahwa seluruh bentuk publikasi ulang telah diizinkan. Sebelum paket dibagikan, DCE memeriksa ketentuan yang berlaku dan mencatat sumber serta tanggal pemeriksaan. Jangan menaruh kredensial atau data pribadi anggota dalam paket bukti.

Jejak data yang dijaga mencakup raw CSV (`SHA-256 2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04`), hasil cleaning S1 (`T1`), salinan S2 sampai S4 dengan `source_event_id` dan `is_synthetic` (`T2`), tabel koreksi deterministik R1 sampai R5 (`T4a`), versi Delta v0 sampai v5 (`T4b`) dan baseline Parquet (`T4c`), agregat `/glc/agregat_demo` (`T5`), serta kunci Redis UAS (`T6`). Kode, seed, checksum, skenario, dan versi dicatat pada setiap log bukti agar seluruh hasil dapat ditelusuri. Analitik hanya memakai baris asli (`is_synthetic = false`).

Satu DataNode dan replikasi satu membatasi pembuktian redundansi. Volume D31 mempertahankan data terhadap siklus container yang diuji, bukan bukti kebal kehilangan disk atau gangguan klaster produksi. Hasil benchmark hanya berlaku pada konfigurasi yang dicatat di `docs/mesin.md`.

## 6. Akses dan batas keamanan

Konfigurasi Compose membuka port host untuk HDFS UI 9870, Redis 6379, Spark UI 4040, dan dashboard 8501 sesuai layanan yang dijalankan. Pemetaan port tidak membuktikan port dapat diakses dari luar karena itu juga bergantung pada jaringan dan firewall. Keterjangkauan eksternal belum diuji pada pekerjaan dokumentasi ini.

Nomor database Redis memisahkan keyspace, bukan kontrol akses atau batas otorisasi pengguna. Jangan mempublikasikan endpoint layanan atau memakai data sensitif untuk demo. Audit binding, autentikasi, dan akses jaringan dilakukan sebelum layanan dibagikan ke luar komputer demo. Dokumen ini tidak mengubah port, ACL, atau firewall.

## 7. Tinjauan DOC05

Status: **Menunggu tinjauan manusia** (seluruh sembilan tahap, analisis 5V, tiga skenario pemanfaatan aktual, jejak provenance, dan batas keamanan telah dilengkapi di repositori, sedangkan pemeriksaan ulang ketentuan penggunaan dataset oleh DCE serta verifikasi makna narasi oleh peninjau manusia belum dilakukan).

| Butir tinjauan DOC05 | Status | Peninjau | Tanggal | Hash berkas yang ditinjau |
|---|---|---|---|---|
| Kelengkapan 9 tahap lifecycle dan rujukan bukti | Menunggu tinjauan manusia | Belum diisi | Belum diisi | Belum diisi |
| Analisis 5V dan pembedaan data asli vs sintetis vs batch | Menunggu tinjauan manusia | Belum diisi | Belum diisi | Belum diisi |
| Tiga skenario pemanfaatan aktual dan batas kesimpulan | Menunggu tinjauan manusia | Belum diisi | Belum diisi | Belum diisi |
| Verifikasi ketentuan penggunaan dataset daring (DCE) | Belum dilakukan | Belum diisi | Belum diisi | Belum diisi |
| Batas keamanan dan akses port (Redis DB bukan kontrol akses) | Menunggu tinjauan manusia | Belum diisi | Belum diisi | Belum diisi |

## 8. Jejak penyalinan CSV skenario, T3a

Pada 23 November 2026, `scripts/salin_skenario_ke_hdfs.py` menyalin CSV hasil T1 dan T2 melalui mount NameNode. Tujuan dibentuk oleh `common.config.jalur_skenario` dan nilai efektif `UAS_ROOT` dicatat dalam log. Ini pemindahan hasil yang sudah ada, bukan akuisisi dataset baru atau cleaning ulang.

Bukti `docs/bukti/uas/T3a_semua.log` mencatat sumber lokal, sumber mount, tujuan HDFS, komit dan hash kode, serta hasil keberadaan, SHA-256 dan ukuran byte S1 sampai S4. Keempatnya lulus. Ukuran masing-masing adalah 6.060.311, 60.928.456, 305.227.354, dan 610.600.567 byte. Checksum sumber dan HDFS sama.

`T3a_negatif.log` membuktikan perubahan satu byte dengan ukuran tetap membuat pemeriksaan checksum gagal dan kode keluar 1. `T3a_s1.log` menunjukkan salinan telah dipulihkan dan ketiga pemeriksaan kembali lulus. `T3a_pengujian.log` mencatat enam uji unit dan checksum raw yang tetap utuh.

## 9. Jejak pemuatan Delta dan Parquet v0 serta pemantauan M1, T3b dan T3c

Pada 23 November 2026, `delta/muat_skenario.py` dan `parquet/muat_skenario.py` memuat keempat skenario S1, S4, S2, dan S3 dari CSV bersih HDFS memakai `common.baca_csv.baca_csv_bersih` ke tabel Delta v0 dan Parquet Snappy berpartisi 21 tahun. Setiap skenario dijalankan tiga ulangan dari keadaan kosong dan dicatat lewat `benchmark/catat.py` ke `results/load.csv`, disertai pemantauan CPU dan RAM container oleh `benchmark/docker_stats.py` ke `results/docker_stats/`.

Bukti `docs/bukti/uas/T3b_s1.log` sampai `T3b_s4.log` dan `T3c_s1.log` sampai `T3c_s4.log` mencatat jumlah baris tepat 11.033 dikali faktor, 23 kolom sesuai skema bersih, 21 partisi tahun, `exceptAll` dua arah 0 baris terhadap CSV sumber maupun antara Parquet dan Delta v0, baris asli 11.033 dengan total korban asli 31.061, riwayat Delta tepat satu commit `WRITE` v0, dan `fsck` NameNode tanpa blok under-replicated. Bukti `docs/bukti/uas/M1_l1.log` mencatat kerapatan sampel paling lama 5,0 detik, batas memori seragam 4 GiB pada empat container inti, dan tidak ada container dashboard.

## 10. Jejak revisi, analitik, benchmark inti, dan dashboard (T4a sampai H, D1 sampai D5, P02 sampai P04)

Pada 23 November 2026, seluruh tahap pemrosesan, analitik, benchmark inti, dan dashboard diselesaikan dan dibuktikan:

- **Revisi dan Q5 (`T4a`, `T4b`, `T4c`, `Q5`):** 32 tabel koreksi deterministik (tersebar dan terkumpul) ditulis ke HDFS dan dirangkum pada `docs/hasil-revisi.md`. Delta menerapkan R1 sampai R5 melalui `MERGE` (riwayat v0 sampai v5 tanpa VACUUM), Parquet menulis ulang hanya partisi terdampak (mtime partisi lain tetap, `exceptAll = 0/0` terhadap Delta v5), dan `results/q5.csv` mencatat 64 baris (`Q5_periksa.log`).
- **Time travel (`Q6`):** Salinan Parquet dibuat tepat sesudah R2 (`parquet_salinan_v2`), lalu Q6 (v2 dibanding v5) mencatat 104 baris di `results/q6.csv` dengan hasil identik antara Delta dan Parquet (`Q6_periksa.log`).
- **Agregasi, bukti pemrosesan paralel, dan interpretasi (`T5`, `P02`, `A1` sampai `B4`, `P03`):** `analitik/agregat.py` menghasilkan 11 tabel v0 dan v5 di HDFS dan `results/analitik/` beserta 9 grafik PNG. `T5_cek_semua.log` lulus seluruh kriteria A1 sampai B4, `pemrosesan_spark.log` serta `docs/bukti/uas/pemrosesan/` menyimpan bukti eksekusi paralel Spark nyata (`local[*]`, 2 task bersamaan, bukan `explain` saja), dan `docs/analisis-uas.md` memuat interpretasi beserta batas kesimpulan untuk 9 entri.
- **Benchmark inti, rekap L1/U1, dan penilaian hipotesis (`T6`, `Q1` sampai `Q4`, `L1`, `U1`, `H`):** `results/load.csv` (48 baris, `L1_rekap.log`), `results/ukuran.csv` (56 baris, `U1_akhir_periksa.log`), `results/q4.csv` (208 baris, `Q4_periksa_semua.log`), `results/q1_q3.csv` (480 hangat, 96 dingin, 32 startup, `Q13_periksa.log`), `results/ringkasan.csv` (128 baris, `H_ringkas.log`), dan `results/hipotesis.md` (`H_hipotesis.log`) seluruhnya diverifikasi beserta sesi M1 tanpa container dashboard.
- **Dashboard (`T7`, `D1` sampai `D5`, `P04`):** Lima halaman hanya-baca Redis (`C71`) dengan pemilih versi v0/v5 dan validasi cakupan lulus 18 uji AppTest di container `dashboard` beserta uji gagal D2 (`docs/bukti/uas/D2_D5_dashboard.log`).
