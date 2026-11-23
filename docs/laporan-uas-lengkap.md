# Laporan Lengkap Proyek Big Data

## Studi Kasus 1: Analisis Katalog Longsor Global NASA (GLC) dan Evaluasi Arsitektur Penyimpanan Berversi (Delta Lake, Parquet, dan Redis)

| Atribut | Keterangan |
|---|---|
| Mata Kuliah / Kelas | Big Data / Kelas D |
| Kelompok | Kelompok 5 |
| Studi Kasus | Studi Kasus 1: NASA Global Landslide Catalog (GLC) |
| Anggota dan Peran | Alif Rasyid Febriansyah (Project Lead dan QA), Gussairi (Data Collection Engineer), alvinrahman79 (Storage Engineer A: Redis), dhimas-ananda (Storage Engineer B: Delta Lake dan Parquet), Helmi Shidqi (Performance Analyst) |
| Jenis Dokumen | Laporan Teknis Lengkap (Referensi Arsip dan Penelusuran) |
| Tanggal Penyusunan | 23 November 2026 |
| Versi Dokumen | Draf Lengkap 1.1 |

---

## Ringkasan Eksekutif

Proyek ini merancang, membangun, dan mengevaluasi alur kerja *batch* Big Data ujung ke ujung untuk dataset **NASA Global Landslide Catalog (GLC)** (`11.033` kejadian asli periode `1988` sampai `2017`) yang diperluas secara sintetis hingga skala `100x` (`1.103.300` baris, `610,60 MB` CSV) guna menguji kinerja, keterlacakan revisi data, dan efisiensi penyajian analitik. Seluruh eksperimen dijalankan di atas testbed Docker satu host dengan batas sumber daya seragam (`4 GB` RAM dan `2 CPU` per layanan) yang memadukan **Hadoop HDFS 3.3.6**, **Apache Spark 3.5.3**, **Delta Lake 3.2.1**, **Apache Parquet (Snappy)**, **Redis 7.4.12**, serta dashboard interaktif berbasis **Streamlit 1.67.0**.

Temuan utama proyek terbagi menjadi tiga kelompok hasil yang saling terverifikasi:

1. **Analitik Domain dan Keterlacakan Revisi (`A1` sampai `B4`, versi `v0` dibanding `v5`):** Pada data asli (`11.033` kejadian, `21` tahun), kejadian paling banyak tercatat pada `2010` (`1.536` kejadian), sedangkan korban jiwa tercatat paling tinggi pada `2013` (`6.361` pada `v0`, `6.397` pada `v5`). Faktor hujan mendominasi pemicu (`8.581` kejadian atau `77,8%` pada `v0`). Namun, pertumbuhan jumlah kejadian pada `2007` sampai `2017` (`10.988` kejadian) bergerak seiring pertumbuhan jumlah sumber berita unik (`230` sumber pada `2007` menjadi `700` sumber pada `2017`), sehingga kenaikan angka tercatat mencerminkan bias cakupan pelaporan dan bukan bukti kenaikan longsor fisik. Penerapan lima putaran revisi (`R1` inferensi negara `<= 100 km`, `R2` normalisasi penanda `test`, serta `R3` sampai `R5` simulasi deterministik) mengubah `3.056` baris unik (`27,7%`), menurunkan baris tanpa kode negara (`XX`) dari `1.562` menjadi `54` (`-1.508`), menghapus `90` penanda `test`, serta mengubah total korban tercatat dari `31.061` menjadi `31.551` (`+490` akibat simulasi `R4`).
2. **Evaluasi Penyimpanan dan Lima Hipotesis (`H1` sampai `H5`):** Dari lima hipotesis yang ditetapkan sebelum pengukuran, **dua didukung (`H4`, `H5`)** dan **tiga tidak didukung (`H1`, `H2`, `H3`)**:
   - **H1 (Tidak didukung):** Latensi p50 hangat Redis (`0,151` sampai `0,390 ms`) ribuan kali lebih cepat dibanding Delta Lake (`354,435` sampai `755,876 ms`) dan Parquet (`200,409` sampai `409,691 ms`) di seluruh `S1` sampai `S4`. Syarat kedua tidak terpenuhi: rasio Spark/Redis hanya naik dari `S1` ke `S4` pada `5` dari `8` pasangan query dan storage, dan turun pada `Q2n` Delta, `Q2n` Parquet, serta `Q3` Delta. Keunggulan latensi Redis terbukti, tetapi keunggulan yang makin besar seiring skala tidak terbukti.
   - **H2 (Tidak didukung):** Pemindaian analitik `Q4` hangat pada Delta Lake tercatat `12,80%` sampai `81,68%` lebih lambat daripada Parquet (`717,942 ms` dibanding `395,172 ms` pada `S4 v5`), melampaui ambang toleransi `< 10%`, karena biaya pembacaan log transaksi `_delta_log` cukup dominan pada pemindaian Snappy berdurasi ~`365` sampai `621 ms`.
   - **H3 (Tidak didukung):** Pada revisi `terkumpul` dalam satu partisi `tahun = 2010`, Parquet juga hanya menulis ulang satu partisi terdampak (`1` berkas), sehingga rasio `file_ditambah` Delta dibanding Parquet bernilai `1,000` (gagal memenuhi ambang `<= 0,5`), sementara ukuran Delta pada `r5` membengkak `5,16` hingga `5,25` kali Parquet (`179,46 MB` dibanding `34,77 MB` pada `S4`) karena riwayat file lama dipertahankan tanpa `VACUUM`.
   - **H4 (Didukung):** Delta Lake mengeksekusi perbandingan historis *time travel* `Q6` (`v2` dibanding `v5`) tanpa salinan persiapan tambahan, sedangkan Parquet membutuhkan salinan penuh tahap `r2` (`rasio = 1,000000`, `33,30 MB` pada `S4`).
   - **H5 (Didukung):** Muat ulang Redis pada `S4 v5` tuntas dalam median `40,151 detik` (`<= 600 detik`) dengan penggunaan memori `719,50 MB` (`< 1.000 MB`).
3. **Ketahanan, Pemulihan, Konkurensi, dan Penyajian Dashboard:** Penghentian paksa di tengah penulisan (`pkill -9`) tidak merusak integritas pembacaan pada Delta Lake maupun Parquet (`110.330` baris utuh pada `S2`). Redis AOF (`appendfsync everysec`) pulih dari `SIGKILL` dalam `3,061` sampai `4,702 detik` dengan `0` kunci hilang dan dapat dibangun ulang dari Delta `v5` dalam `66,469 detik` pada `S4`. Pada beban `50` klien paralel selama `60 detik` (`S4 v5`), Redis melayani `5.649,04 QPS` (`p50 Q1 6,728 ms`), jauh melampaui Parquet (`6,08 QPS`) dan Delta (`2,84 QPS`) dengan `0` ketidakcocokan hasil. Seluruh ringkasan disajikan pada lima halaman dashboard Streamlit hanya-baca Redis yang lulus `18` pengujian otomatis dan terverifikasi secara visual.

---

## Bab 1. Pendahuluan, Kasus Bisnis, dan Ukuran Keberhasilan

### 1.1 Latar Belakang Masalah

Katalog bencana alam berskala global seperti NASA Global Landslide Catalog (GLC) dikumpulkan dari berita media, laporan ilmiah, dan basis data pemerintah yang terus mengalami pemutakhiran serta perbaikan kualitas data, misalnya pengisian kode negara yang kosong, pembersihan catatan uji coba, atau revisi jumlah korban dan ketelitian koordinat. Dalam praktiknya, tim analis dan peneliti menghadapi dua tantangan teknis sekaligus:

1. **Keterlacakan revisi (*auditability* dan *reproducibility*):** Ketika tabel data diperbarui langsung dengan menimpa berkas lama, peneliti kehilangan jejak kondisi data sebelum revisi dan tidak dapat membuktikan bagaimana perubahan isi memengaruhi statistik agregat.
2. **Kesenjangan latensi antara pemrosesan analitik dan penyajian interaktif:** Format kolumnar di sistem berkas terdistribusi (Parquet dan Delta Lake di HDFS) efisien untuk pemindaian analitik *batch* dan penyimpanan terkompresi, tetapi terlalu lambat bila dipanggil langsung untuk setiap klik filter pada dashboard interaktif atau permintaan banyak klien secara bersamaan.

### 1.2 Pengguna Sasaran dan Kebutuhan

Sistem dirancang untuk melayani tiga peran pengguna utama:

- **Peneliti kebencanaan:** Membutuhkan kepastian versi katalog yang sedang dibaca (`v0` sebelum revisi atau `v5` sesudah revisi), perincian perubahan isi per putaran, serta pemisahan tegas antara data kosong dan nilai nol agar interpretasi tingkat keparahan kejadian tidak bias.
- **Pengguna dashboard dan pembuat ringkasan:** Membutuhkan halaman visualisasi responsif untuk melihat tren tahunan, sebaran musiman, profil negara, dan cakupan sumber berita tanpa memicu pemindaian ulang tabel besar pada setiap interaksi.
- **Pengembang dan insinyur data:** Membutuhkan bukti empiris mengenai trade-off antara **Delta Lake**, **Parquet**, dan **Redis** dalam hal waktu muat, pertumbuhan ruang simpan, biaya revisi, *time travel*, ketahanan kegagalan, serta konkurensi klien.

### 1.3 Ukuran Keberhasilan dan Batasannya

| Dimensi Kebutuhan | Ukuran Keberhasilan yang Diperiksa | Batas Interpretasi |
|---|---|---|
| Hasil dapat dipercaya | Kecocokan nilai agregat antara keluaran Spark (`analitik/agregat.py`), pemeriksa independen dari CSV mentah (`analitik/cek_agregat.py`), serta kesetaraan penuh (`exceptAll = 0`) antara Delta Lake, Parquet, dan Redis pada seluruh skenario `S1` sampai `S4` | Kecocokan komputasi tidak membuktikan kebenaran faktual seluruh laporan kejadian di lapangan pada katalog NASA |
| Perubahan dapat ditelusuri | Riwayat versi Delta `v0` sampai `v5` terekam utuh, tabel koreksi deterministik `R1` sampai `R5` terdokumentasi di `docs/hasil-revisi.md`, dan selisih agregat tercatat pada `results/analitik/b3.csv` serta `results/q6.csv` | `R1` adalah inferensi spasial berjarak paling jauh `100 km`, sedangkan `R3` sampai `R5` adalah revisi simulasi, bukan koreksi resmi NASA |
| Respons dan biaya penyimpanan terukur | Pengujian lima hipotesis `H1` sampai `H5` berdasarkan ambang tetap yang ditetapkan sebelum eksperimen (`results/hipotesis.md`, `results/ringkasan.csv`) serta uji ketahanan, pemulihan, dan konkurensi | Hasil kinerja hanya berlaku pada spesifikasi testbed satu host Docker dengan batas `4 GB` RAM dan `2 CPU` per layanan (`docs/mesin.md`) |
| Ringkasan siap dipakai di dashboard | Lima halaman Streamlit hanya-baca Redis menampilkan angka identik dengan tabel agregat pada `v0` dan `v5`, lolos `18` uji otomatis dan verifikasi tangkapan layar | Tidak dilakukan studi pengguna lapangan (*usability study*) atau pengukuran penghematan waktu kerja pengguna |

---

## Bab 2. Identifikasi Data, Analisis 5V, dan Desain Skala serta Revisi

### 2.1 Identifikasi Sumber Data dan Pembersihan Awal

Dataset sumber adalah **Global Landslide Catalog Export** yang diterbitkan oleh NASA Goddard Space Flight Center (`https://data.nasa.gov/dataset/global-landslide-catalog-export`), diunduh pada `28 Oktober 2026` sebagai arsip lokal `data/raw/Global_Landslide_Catalog_Export_rows.csv` (`docs/data.md`). Rujukan ilmiah utama katalog ini adalah Kirschbaum et al. (2010) dan Kirschbaum et al. (2015).

Karakteristik verifikasi berkas mentah dan hasil pembersihan:

- **Integritas berkas mentah:** Ukuran `8.479.717 byte`, SHA-256 `2c4898899dd4f373c4320e121c5b655ebb5394d431fa42e57ec4828d07d48b04`, terdiri dari `11.060` baris fisik yang merepresentasikan tepat `11.033` record kejadian. Selisih `26` baris fisik berasal dari `7` record yang memuat teks deskripsi multibaris (*multiline quoted text*), yakni `event_id` `955`, `4713`, `7148`, `10276`, `10799`, `10568`, dan `10979`. Oleh karena itu, seluruh pembacaan CSV memakai parser multibaris (`common/baca_csv.py`) agar tidak terjadi pemecahan baris palsu.
- **Skema bersih terketik:** Dari `31` kolom mentah, proses pembersihan (`scripts/data/bersihkan.py`) menyaring dan menstandarkan menjadi `23` kolom bertipe eksplisit, termasuk kolom turunan `tahun`, `bulan` (berbasis UTC), `is_synthetic` (`false` untuk seluruh data asli), dan `source_event_id`. Rentang tahun meliputi `21` nilai tahun berbeda dari `1988` hingga `2017` (`10.988` kejadian berada pada rentang utama `2007` sampai `2017`, sedangkan hanya `45` kejadian tercatat sebelum `2007`).
- **Penanganan nilai kosong:** Nilai kosong pada `fatality_count` (`1.385` baris atau `12,6%` pada `v0`) dan `country_code` (`1.562` baris pada `v0`) dipertahankan sebagai `null` dan **tidak pernah dikonversi menjadi nol**.

### 2.2 Analisis 5V dan Batas Klaim

| Dimensi 5V | Karakteristik Aktual dalam Proyek | Batas Klaim yang Dijaga |
|---|---|---|
| **Volume** | Skala dasar `S1` berisi `11.033` record (`6,06 MB` CSV bersih). Skala uji `S2` (`10x`), `S3` (`50x`), dan `S4` (`100x`) mencapai `1.103.300` record (`610,60 MB` CSV bersih). Ukuran Delta `S4 r5` mencapai `179,46 MB` dan Redis `S4 v5` mencapai `719,50 MB` (`1.103.724` kunci) | Pembesaran `S2` sampai `S4` adalah data sintetis untuk menguji skalabilitas penyimpanan dan latensi query, bukan penemuan kejadian longsor baru. Seluruh analitik domain (`A1` sampai `B4`) hanya memakai baris asli (`is_synthetic = false`) |
| **Velocity** | Seluruh alur bersifat pemrosesan *batch* atas snapshot CSV serta lima putaran revisi berkala (`R1` sampai `R5`). Lapisan Redis melayani bacaan sub-milidetik (`0,15` sampai `0,39 ms`) dari hasil agregasi *batch* | Tidak ada ingest aliran data *realtime* atau *streaming* (misalnya Kafka atau Structured Streaming). Kecepatan baca Redis bukan bukti pemrosesan kejadian waktu nyata |
| **Variety** | Format tabular CSV memuat cap waktu UTC, koordinat geospasial (`latitude`, `longitude`), atribut kategoris (`landslide_category`, `landslide_trigger`, `landslide_size`, `location_accuracy`), metrik numerik (`fatality_count`, `injury_count`), serta teks bebas multibaris | Keragaman tipe kolom dalam satu file CSV tidak diklaim sebagai pemrosesan data tidak terstruktur multimedia (citra satelit, audio, atau video) berskala besar |
| **Veracity** | Masalah kualitas data ditangani dan diukur secara terbuka: `1.385` nilai korban kosong pada `v0`, `1.562` negara kosong, `90` penanda `test`, ketimpangan ketelitian lokasi antarnegara (`B4`), serta bias cakupan sumber berita (`B2`) | Inferensi negara `R1` tidak setara dengan verifikasi lapangan NASA. Pemisahan nilai kosong dan nol dijaga di seluruh kueri agregasi dan tampilan dashboard |
| **Value** | Menghasilkan audit dampak revisi `v0` dibanding `v5`, pembacaan tren kejadian yang dikontekstualisasikan terhadap cakupan sumber berita, serta dasar kuantitatif pemilihan arsitektur penyimpanan berlapis (`Delta + Redis`) | Manfaat operasional lapangan, nilai ekonomi langsung, penghematan waktu pengguna, dan kemampuan peringatan dini bencana tidak diuji dalam studi ini |

### 2.3 Pembesaran Skala Sintetis (`S1` sampai `S4`)

Untuk mengevaluasi penskalaan beban penyimpanan tanpa merusak statistik domain, `scripts/data/perbesar.py` membangkitkan dataset `S2` (`10x`), `S3` (`50x`), dan `S4` (`100x`) secara deterministik menggunakan `seed = 42`. Setiap salinan sintetis (`k = 1 .. f-1`) diberi `event_id = source_event_id + k * 1.000.000`, `is_synthetic = true`, pergeseran koordinat acak paling jauh `0,5` derajat (dibulatkan 5 angka desimal di dalam batas lintang/bujur), serta pergeseran tanggal di dalam tahun yang sama agar distribusi `21` partisi tahun tetap proporsional.

| Skenario | Faktor Skala | Jumlah Baris | Ukuran CSV Bersih (byte) | Ukuran CSV Bersih (MB) |
|---|---:|---:|---:|---:|
| `S1` | 1x (asli) | `11.033` | `6.060.311` | `6,06` |
| `S2` | 10x | `110.330` | `60.928.456` | `60,93` |
| `S3` | 50x | `551.650` | `305.227.354` | `305,23` |
| `S4` | 100x | `1.103.300` | `610.600.567` | `610,60` |

Sumber: `docs/data.md` dan `results/ukuran.csv`.

### 2.4 Desain Lima Putaran Revisi (`R1` sampai `R5`)

Lima putaran revisi dirancang oleh `scripts/data/revisi.py` dan didokumentasikan secara rinci pada `docs/hasil-revisi.md`. Setiap putaran mengubah himpunan kolom yang saling lepas sehingga urutan penerapan dari `v0` ke `v5` menghasilkan keadaan akhir yang konsisten dan deterministik. Untuk menguji sensitivitas pola distribusi pembaruan pada `Q5`, putaran `R3` sampai `R5` disiapkan dalam dua varian: `tersebar` (lintas seluruh partisi tahun) dan `terkumpul` (seluruh baris koreksi terkonsentrasi pada satu partisi tunggal `tahun = 2010`).

| Putaran | Klasifikasi | Aturan Perubahan Kolom | Baris `S1` | Baris `S2` | Baris `S3` | Baris `S4` |
|---|---|---|---:|---:|---:|---:|
| `R1` | Inferensi spasial | Mengisi `country_code` dan `country_name` kosong dari tetangga bernegara terdekat dalam jarak haversine `<= 100 km` (diwariskan lewat `source_event_id` pada `S2` sampai `S4`) | `1.508` | `15.080` | `75.400` | `150.800` |
| `R2` | Pembersihan penanda | Menormalisasi `event_import_source` dari `test` menjadi `glc` | `90` | `900` | `4.500` | `9.000` |
| `R3` | Simulasi (1%) | Menggeser `latitude`/`longitude` sebesar `0,001` derajat dan mengubah `location_accuracy` menjadi `exact` (`xxhash64(event_id, 3)`) | `110` | `1.103` | `5.517` | `11.033` |
| `R4` | Simulasi (5%) | Menambah `1` pada `fatality_count` dan `injury_count` terisi, atau `0` bila semula `null` (`xxhash64(event_id, 4)`) | `552` | `5.517` | `27.583` | `55.165` |
| `R5` | Simulasi (10%) | Mengubah `landslide_trigger` (`unknown -> rain`, lainnya `-> unknown`) dan `landslide_size` (`unknown -> medium`, lainnya `-> unknown`, `xxhash64(event_id, 5)`) | `1.103` | `11.033` | `55.165` | `110.330` |

**Batas tegas:** `R1` adalah inferensi geografis (menyisakan `54` baris `S1` tanpa tetangga dalam `100 km`, dengan lima pengisi terbanyak `US 613`, `IN 235`, `NP 67`, `CA 60`, dan `ID 55`), `R2` adalah normalisasi metadata impor, sedangkan `R3` sampai `R5` semata-mata simulasi untuk mengukur biaya revisi penyimpanan, *time travel*, dan kepekaan metrik analitik. Nilai hasil `R3` sampai `R5` tidak boleh dikutip sebagai kejadian bencana nyata.

---

## Bab 3. Arsitektur Penyimpanan, Testbed, dan Reproduksibilitas

### 3.1 Diagram Alur Arsitektur Sistem

Arsitektur menerapkan pola penyimpanan berlapis (*lakehouse + serving layer*). HDFS menyimpan data mentah, tabel analitik berversi (Delta Lake), dan baseline non-versi (Parquet). Apache Spark menjalankan pembersihan, revisi, agregasi, serta benchmark, sedangkan Redis menyajikan ringkasan pra-agregasi berlatensi sub-milidetik untuk dashboard Streamlit yang bersifat hanya-baca.

```mermaid
flowchart LR
    RAW["CSV Mentah NASA GLC\n11.033 baris asli"] --> PREP["Pembersihan & Skala Sintetis\nS1..S4 (1x..100x)"]
    PREP --> HDFS_CSV["HDFS: CSV Bersih\n& Tabel Koreksi R1..R5"]
    HDFS_CSV --> DELTA["HDFS: Delta Lake 3.2.1\nRiwayat penuh v0..v5\n(21 partisi tahun, ACID, Time Travel)"]
    HDFS_CSV --> PARQ["HDFS: Parquet Snappy\nKeadaan terbaru v5\n(+ salinan manual v2 utk Q6)"]
    DELTA --> SPARK["Apache Spark 3.5.3\nlocal[*] (2 CPU, 4 GB RAM)\nAgregasi A1..B4 & Benchmark Q1..Q6"]
    PARQ --> SPARK
    SPARK --> AGG["HDFS & Repo: Tabel Agregat\nresults/analitik/*.csv & grafik PNG"]
    SPARK --> REDIS["Redis 7.4.12 (AOF everysec)\nServing Layer: v0, v5 & selisih\n(glc:current = 5)"]
    REDIS --> DASH["Dashboard Streamlit 1.67.0\n5 Halaman Hanya-Baca\n(Ringkasan..Versi data)"]
```

### 3.2 Desain Pemisahan Peran Versi (`v0` sampai `v5` di Delta vs `v0` dan `v5` di Redis/Dashboard)

Perbedaan jumlah versi yang tersimpan pada tiap komponen bukan inkonsistensi, melainkan keputusan arsitektur yang disengaja sesuai peran masing-masing lapisan:

- **Delta Lake (HDFS):** Menyimpan **seluruh enam versi `v0` sampai `v5`** secara penuh (`v0` = muat awal `WRITE`, diikuti `v1`=`R1`, `v2`=`R2`, `v3`=`R3`, `v4`=`R4`, `v5`=`R5` melalui operasi `MERGE` tanpa `VACUUM`). Seluruh riwayat ini dibutuhkan untuk mengukur pertumbuhan ruang simpan per putaran (`results/ukuran.csv`), biaya revisi (`Q5`), dan *time travel* antarversi (`Q6`: `v2` dibanding `v5`).
- **Parquet (HDFS):** Tidak memiliki log transaksi bawaan, sehingga direktori utama hanya menyimpan keadaan terbaru (`v5` setelah `R5`). Untuk mendukung perbandingan `Q6` secara adil, sistem membuat satu salinan direktori manual (`parquet_salinan_v2`) tepat setelah `R2` sebelum `R3` diterapkan.
- **Redis dan Dashboard:** Berperan sebagai lapisan penyajian interaktif di memori RAM. Menyimpan seluruh enam salinan versi di RAM tidak efisien (`6x` lipat konsumsi memori pada `S4`). Karena itu, Redis hanya memuat **dua titik acuan** yaitu `v0` (sebelum seluruh revisi) dan `v5` (sesudah seluruh lima putaran revisi), ditambah kunci selisih `glc:selisih:v0:v5` dan penunjuk versi aktif `glc:current = 5`. Dengan pola ini, pengguna dashboard dapat membandingkan kondisi awal dan akhir secara instan tanpa membebani RAM.

### 3.3 Spesifikasi Testbed dan Versi Perangkat Lunak Terkunci

Seluruh pengukuran dilakukan pada satu mesin host dengan batas sumber daya container yang seragam agar perbandingan antarpenyimpanan adil dan terkendali (`docs/mesin.md`, `docs/versi.md`):

| Komponen | Spesifikasi / Versi Terkunci | Keterangan |
|---|---|---|
| Perangkat keras host | ASUS TUF Dash F15 FX517ZC, Intel Core i5-12450H (8 core, 12 logical CPU), RAM `33.962.700.800 byte` (~`31,6 GiB`) | OS Windows 11 Home `10.0.26300`, ruang kosong disk C `46,84 GB` dan D `73,67 GB` saat uji |
| Runtime container | Docker Engine `29.1.3`, Docker Compose `v2.40.3-desktop.1` | Alokasi Docker VM: `12` CPU dan `16.574.578.688 byte` RAM (~`15,4 GiB`) |
| Batas sumber daya container | `4 GB` (`4.294.967.296 byte`) RAM dan `2 CPU` (`2.000.000.000` NanoCpus) per layanan | Seragam untuk `namenode`, `datanode`, `redis`, `spark`, dan `dashboard` (profil opsional, dihentikan saat benchmark) |
| Hadoop HDFS | `3.3.6` (1 NameNode + 1 DataNode, faktor replikasi `1`) | Persistensi memakai volume bernama `hdfs_namenode` dan `hdfs_datanode` |
| Apache Spark dan Delta | PySpark `3.5.3`, `delta-spark 3.2.1`, Java OpenJDK `17.0.21` | `master=local[*]`, `spark.driver.memory=2g`, `spark.sql.shuffle.partitions=8`, zona waktu `UTC` |
| Redis dan klien Python | Redis `7.4.12` (`appendonly yes`, `appendfsync everysec`), `redis-py 5.0.8` | DB `0` untuk arsip awal, DB `3` untuk ruang kerja UAS (`glc:*`) |
| Python dan visualisasi | Python `3.11.18`, Streamlit `1.67.0`, matplotlib `3.10.1` | Dashboard hanya-baca Redis (port `8501`), tanpa akses HDFS/Spark |

### 3.4 Ringkasan Instalasi dan Reproduksibilitas dari Nol

Langkah reproduksi lengkap dari repositori bersih terdokumentasi pada `README.md` (bagian Alur Reproduksi UAS dari Nol). Secara ringkas, alurnya mencakup: (1) menjalankan empat layanan inti melalui `docker compose up -d namenode datanode redis spark`, (2) mengeksekusi pembersihan `S1` dan pembangkitan `S2` sampai `S4` lalu menyalin ke HDFS dengan verifikasi SHA-256, (3) memuat Delta `v0` dan Parquet `v0`, (4) membangkitkan tabel koreksi `R1` sampai `R5` lalu menjalankan revisi dan benchmark `Q5` serta `Q6`, (5) menjalankan agregasi analitik `analitik/agregat.py` dan pemeriksa independen `analitik/cek_agregat.py`, (6) memuat Redis dan menjalankan benchmark `Q1` sampai `Q4`, rekap `ringkasan.csv`, dan penilaian `hipotesis.md`, serta (7) menyalakan dashboard dengan `docker compose --profile dashboard up -d dashboard` dan memverifikasi integritas melalui `python benchmark/periksa_uas.py`.

---

## Bab 4. Pemrosesan Batch dan Bukti Eksekusi Paralel Apache Spark

### 4.1 Mekanisme Agregasi dan Validasi Dua Lapis

Seluruh tabel analitik domain (`11` tabel CSV pada `results/analitik/*.csv`, mencakup `A1` sampai `B4` pada `v0` dan `v5` beserta tabel pendukung `negara_kode.csv` dan `top10_negara.csv`) dihitung oleh `analitik/agregat.py` menggunakan filter eksplisit `is_synthetic = false` agar pembesaran sintetis tidak pernah mencemari hasil kebencanaan. Kebenaran keluaran diverifikasi dua lapis oleh `analitik/cek_agregat.py`:

1. **Verifikasi lintas sumber (independen):** Hasil agregasi Spark pada `v0` dicocokkan baris demi baris terhadap perhitungan ulang Python murni langsung dari CSV mentah.
2. **Verifikasi lintas penyimpanan:** Hasil agregasi dari tabel Delta Lake dicocokkan terhadap hasil agregasi dari tabel Parquet pada seluruh `10` tabel pembanding untuk `v0` dan `v5` (`0` perbedaan).

### 4.2 Bukti Eksekusi Paralel Spark Aktual

Untuk membuktikan bahwa Spark benar-benar mengeksekusi rencana fisik paralel dengan pemindaian kolumnar dan *shuffle* agregasi (bukan sekadar memanggil `explain()`), proyek merekam eksekusi nyata query analitik `Q4` (agregasi jumlah kejadian dan korban menurut `tahun` dan `landslide_category`) pada dataset `S4` Delta `v0` (`1.103.300` baris) melalui `scripts/bukti_pemrosesan_spark.py` dengan keluaran `docs/bukti/uas/pemrosesan_spark.log` serta artefak JSON/teks di `docs/bukti/uas/pemrosesan/`.

| Parameter / Bukti Eksekusi | Nilai Aktual Tercatat | Sumber Artefak |
|---|---|---|
| Beban uji dan hasil | `Q4` pada `S4` Delta `v0`: `1.103.300` baris -> `112` grup, total korban `3.106.100`, durasi `1.632,292 ms` | `docs/bukti/uas/pemrosesan_spark.log` |
| Konfigurasi efektif Spark | `master = local[*]`, `defaultParallelism = 2`, `partisi_input = 2`, `spark.sql.shuffle.partitions = 8`, `adaptive.enabled = true`, `timeZone = UTC` | `docs/bukti/uas/pemrosesan_spark.log` |
| Rencana fisik utama | `Scan parquet` (hanya 3 kolom: `landslide_category`, `fatality_count`, `tahun`) -> `HashAggregate` (parsial `count`, `sum`) -> `Exchange hashpartitioning(8)` -> `HashAggregate` (final) -> `AdaptiveSparkPlan` | `docs/bukti/uas/pemrosesan/q4_s4_delta_v0_explain.txt` |
| Total stage dan task | `16` stage selesai (`206` task tuntas lintas pembacaan `_delta_log` dan eksekusi query) | `docs/bukti/uas/pemrosesan/q4_s4_delta_v0_stages.json` |
| Eksekusi paralel nyata | Stage pemindaian utama (`stage id = 13`) menjalankan `2` task secara bersamaan membaca `1.103.300` record masukan dan memadatkannya menjadi `112` record *shuffle* ke stage final (`stage id = 15`). Puncak konkurensi lintas stage pembacaan log Delta dan query mencapai `4` task bersamaan | `docs/bukti/uas/pemrosesan/q4_s4_delta_v0_jobs.json`, `stages.json` |

**Batas klaim paralelisme:** Eksekusi berlangsung dalam mode `local[*]` pada satu container Spark berbatas `2 CPU` di satu host Docker. Paralelisme yang dibuktikan adalah paralelisme *multi-thread* pada satu node lokal dengan agregasi dua tahap (*map-side partial aggregate* + *hash shuffle*), bukan eksekusi klaster terdistribusi banyak mesin (*multi-node YARN/Kubernetes*).

---

## Bab 5. Hasil Analitik Domain (`A1` sampai `B4`) dan Dampak Revisi (`v0` dibanding `v5`)

Seluruh sembilan pertanyaan analitik (`A1` sampai `A5` dan `B1` sampai `B4`) dihitung pada `11.033` kejadian asli (`is_synthetic = false`) untuk versi `v0` (awal) dan `v5` (sesudah `R1` sampai `R5`), didokumentasikan secara lengkap pada `docs/analisis-uas.md` serta tabel `results/analitik/*.csv`.

### 5.1 Tren Tahunan dan Kategori Longsor (`A1`)

Data mencakup `21` tahun berbeda (`1988` sampai `2017`) yang terbagi ke dalam `112` kombinasi `(tahun, landslide_category)`. Hanya `45` kejadian yang tercatat sebelum `2007`, mencerminkan fase awal pengumpulan katalog sebelum operasi rutin dimulai pada `2007`. Puncak jumlah kejadian tercatat pada `2010` (`1.536` kejadian), sedangkan puncak korban jiwa tercatat pada `2013` (`6.361` pada `v0` dan `6.397` pada `v5`, terutama dipicu peristiwa ekstrem Kedarnath di India). Akibat simulasi `R4`, total korban agregat meningkat dari `31.061` (`v0`) menjadi `31.551` (`v5`, selisih `+490`).

![Tren Tahunan Kejadian Longsor Tercatat v0 dan v5 Berimpit Identik (A1)](../results/analitik/grafik/a1.png)

*Sumber: `results/analitik/a1.csv` dan `results/analitik/grafik/a1.png`. Batas: fluktuasi tahunan dipengaruhi intensitas pelaporan media (lihat `B2`), sehingga bukan ukuran langsung perubahan frekuensi longsor geologis.*

### 5.2 Pola Musiman Bulanan (`A2`)

Distribusi bulanan bersifat identik antara `v0` dan `v5` karena tidak ada putaran revisi yang mengubah `event_date` atau `bulan`. Kejadian tertinggi terkonsentrasi pada pertengahan tahun (musim monsun Belahan Bumi Utara dan topan tropis): **Juli (`1.294`)**, **Agustus (`1.149`)**, dan **Juni (`988`)**, sedangkan jumlah terendah tercatat pada **November (`643`)**, **Oktober (`736`)**, dan **Mei (`796`)**. Pasangan unik `(bulan, kode_negara)` bertambah dari `754` (`v0`) menjadi `787` (`v5`) setelah inferensi negara `R1`.

![Distribusi Bulanan Kejadian Longsor (A2)](../results/analitik/grafik/a2.png)

*Sumber: `results/analitik/a2.csv` dan `results/analitik/grafik/a2.png`. Batas: agregasi global mencampur pola musim hujan belahan utara dan selatan.*

### 5.3 Konsentrasi Negara dan Dampak Pengisian Kode Negara (`A3`)

Terdapat `141` kelompok kode negara (`140` kode ISO ditambah kelompok `XX` untuk "Tanpa negara"). Pada `v0`, kelompok `XX` menempati peringkat kedua terbanyak dengan `1.562` kejadian (`2.183` korban). Setelah `R1` mengisi `1.508` kode negara menggunakan tetangga terdekat berjarak `<= 100 km`, `XX` menyusut menjadi `54` kejadian (`234` korban), sementara enam negara dengan kejadian tercatat terbanyak tetap **US**, **IN**, **PH**, **NP**, **CN**, dan **ID** dengan kenaikan jumlah kejadian dan korban masing-masing:

| Kode Negara | Kejadian `v0` | Korban `v0` | Kejadian `v5` | Korban `v5` | Catatan Utama |
|---|---:|---:|---:|---:|---|
| `US` (Amerika Serikat) | `2.992` | `96` | `3.605` | `279` | Kejadian terbanyak, korban relatif rendah per kejadian |
| `IN` (India) | `1.265` | `7.069` | `1.500` | `7.317` | Total korban jiwa tertinggi di katalog |
| `PH` (Filipina) | `675` | `1.847` | `728` | `1.887` | Tingginya kontribusi hujan lebat dan siklon tropis |
| `NP` (Nepal) | `481` | `1.473` | `548` | `1.554` | Rasio korban terhadap kejadian tinggi di wilayah pegunungan |
| `CN` (Tiongkok) | `426` | `4.945` | `458` | `5.114` | Korban tertinggi kedua dengan jumlah laporan lebih sedikit |
| `ID` (Indonesia) | `355` | `1.697` | `410` | `1.815` | Peringkat keenam jumlah kejadian, `1.697` sampai `1.815` korban |
| `XX` (Tanpa negara) | `1.562` | `2.183` | `54` | `234` | Turun `1.508` baris berkat inferensi jarak `R1` (`<= 100 km`) |

![Peringkat Negara Berdasarkan Kejadian dan Korban (A3)](../results/analitik/grafik/a3.png)

*Sumber: `results/analitik/a3.csv` dan `results/analitik/grafik/a3.png`. Batas: tingginya jumlah kejadian di `US` dipengaruhi aksesibilitas laporan berbahasa Inggris, bukan bukti bahwa `US` memiliki risiko longsor tertinggi di dunia.*

### 5.4 Kejadian Ekstrem Korban Jiwa Teratas (`A4`)

Sebaran korban sangat menceng (*heavy-tailed*): tiga kejadian teratas saja menyumbang `8.865` korban atau `28,5%` dari total `31.061` korban di seluruh katalog pada `v0`. Sepuluh kejadian terbesar global pada `v0` adalah `event_id` `4924` (`IN`, `5.000`), `6009` (`AF`, `2.100`), `2218` (`CN`, `1.765`), `1078` (`TW`, `491`), `4652` (`PH`, `430`), `2989` (`BR`, `424`), `1538` (`UG`, `388`), `2990` (`BR`, `378`), `10790` (`XX`, `329`), dan `10029` (`XX`, `312`). Pada `v5`, `event_id` `4924` berubah menjadi `5.001` (simulasi `R4`), `10790` terisi negara `CO` dengan `330` korban (`R1` + `R4`), dan `10029` terisi negara `SL` (`312` korban, `R1`). Khusus Indonesia (`ID`), tiga kejadian dengan korban terbesar adalah `event_id` `6437` (`240`), `2542` (`145`), dan `6503` (`108`).

![Sepuluh Kejadian dengan Korban Terbesar (A4)](../results/analitik/grafik/a4.png)

*Sumber: `results/analitik/a4.csv` dan `results/analitik/grafik/a4.png`.*

### 5.5 Distribusi Pemicu dan Ukuran Longsor (`A5`)

Terdapat `81` kombinasi `(pemicu, ukuran)`. Pada `v0`, pemicu terkait curah hujan mendominasi sebesar `8.581` kejadian (`77,8%`): `downpour` (`4.680`), `rain` (`2.592`), `continuous_rain` (`748`), dan `tropical_cyclone` (`561`), diikuti `unknown` (`1.691`), `snowfall_snowmelt` (`135`), dan nilai kosong (`23`). Dari sisi ukuran pada `v0`, kategori `medium` (`6.551`) dan `small` (`2.767`) mencakup `84,5%` kejadian, diikuti `unknown` (`851`), `large` (`750`), `very_large` (`102`), kosong (`9`), dan `catastrophic` (`3`). Pada `v5`, simulasi `R5` meningkatkan pemicu `unknown` sebesar `+791` menjadi `2.482` dan ukuran `unknown` menjadi `1.808`.

![Sebaran Pemicu dan Ukuran Longsor (A5)](../results/analitik/grafik/a5.png)

*Sumber: `results/analitik/a5.csv` dan `results/analitik/grafik/a5.png`.*

### 5.6 Keparahan Korban Menurut Pemicu dan Penanganan Nilai Kosong (`B1`)

Untuk menjaga kejujuran statistik, penyebut rata-rata korban (`B1`) hanya menghitung baris dengan `fatality_count` terisi, sementara baris kosong dilaporkan terpisah. Pada `v0` (`124` grup kombinasi pemicu-ukuran, `2` grup berpenyebut kosong), sebanyak `9.648` baris memiliki nilai korban terisi (`2.442` bernilai `> 0` dan `7.206` atau `74,7%` bernilai `0`) dan `1.385` baris (`12,6%`) bernilai kosong, menghasilkan rata-rata tertimbang `3,219424` korban per kejadian terisi. Pada pemicu dengan minimal `20` observasi terisi, rata-rata korban tertinggi tercatat pada `monsoon` (`6,482`), `tropical_cyclone` (`6,108`), `earthquake` (`5,230`), `continuous_rain` (`5,081`), dan `mining` (`4,341`). Pada `v5`, akibat aturan `R4` yang mengubah nilai `null -> 0` dan menambah `+1` pada nilai terisi untuk `5%` sampel, baris terisi naik menjadi `9.710` (`2.816 > 0`, `6.894 = 0`), baris kosong turun menjadi `1.323`, dan rata-rata tertimbang naik menjadi `3,249331`.

![Rata-rata Korban dan Proporsi Nilai Kosong Menurut Pemicu (B1)](../results/analitik/grafik/b1.png)

*Sumber: `results/analitik/b1.csv` dan `results/analitik/grafik/b1.png`. Batas: nilai rata-rata sangat peka terhadap pencilan ekstrem (`A4`) dan bukan klaim kausalitas fisik tunggal.*

### 5.7 Keterkaitan Jumlah Kejadian dan Cakupan Sumber Pelaporan (`B2`)

Analisis `B2` memfokuskan rentang operasi utama `2007` sampai `2017` (`10.988` kejadian, identik antara `v0` dan `v5`). Jumlah sumber berita berbeda (`source_name`) bergerak searah dengan jumlah kejadian tercatat: `2007` mencatat `412` kejadian dari `230` sumber, `2008` (`553` dari `300`), `2009` (`423` dari `235`), melonjak tajam pada `2010` (`1.536` dari `605`), lalu `2011` (`1.324` dari `540`), turun pada `2012` (`794` dari `316`), dan kembali naik secara konsisten dari `2013` (`1.132` dari `462`), `2014` (`1.035` dari `524`), `2015` (`1.341` dari `636`), `2016` (`1.183` dari `668`), hingga `2017` (`1.255` dari `700` sumber). Pola ini menegaskan bahwa tren jumlah kejadian dalam katalog tidak boleh dibaca terpisah dari ekspansi cakupan media.

![Jumlah Kejadian dan Sumber Pelaporan Unik 2007-2017 (B2)](../results/analitik/grafik/b2.png)

*Sumber: `results/analitik/b2.csv` dan `results/analitik/grafik/b2.png`.*

### 5.8 Audit Dampak Revisi `v0` dibanding `v5` (`B3`)

Tabel `B3` merangkum dampak gabungan lima putaran revisi terhadap `11.033` baris asli. Total `3.056` baris unik mengalami perubahan pada sedikitnya satu kolom (`27,7%` dari dataset `S1`).

| Indikator Audit | Nilai `v0` | Nilai `v5` | Selisih | Sumber Perubahan | Klasifikasi |
|---|---:|---:|---:|---|---|
| Total baris asli | `11.033` | `11.033` | `0` | Tetap | Tidak ada penambahan/penghapusan |
| Baris unik berubah (gabungan `R1`..`R5`) | `0` | `3.056` | `+3.056` | `R1` sampai `R5` | Campuran inferensi, pembersihan, simulasi |
| Baris tanpa kode negara (`XX`) | `1.562` | `54` | `-1.508` | `R1` | Inferensi spasial `<= 100 km` |
| Baris bertanda `event_import_source = test` | `90` | `0` | `-90` | `R2` | Normalisasi penanda metadata |
| Baris berketelitian lokasi `exact` | `1.386` | `1.484` | `+98` | `R3` | Simulasi deterministik 1% |
| Total korban jiwa tercatat (`fatality_count`) | `31.061` | `31.551` | `+490` | `R4` | Simulasi deterministik 5% |
| Baris dengan `landslide_trigger = unknown` | `1.691` | `2.482` | `+791` | `R5` | Simulasi deterministik 10% |

![Ringkasan Dampak Revisi v0 dibanding v5 (B3)](../results/analitik/grafik/b3.png)

*Sumber: `results/analitik/b3.csv` dan `results/analitik/grafik/b3.png`. Batas: perbandingan `v0` dibanding `v5` adalah audit versi katalog, bukan eksperimen A/B testing perilaku pengguna.*

### 5.9 Ketelitian Lokasi Spasial Antarnegara (`B4`)

Analisis `B4` memetakan distribusi `location_accuracy` per negara (`569` kombinasi pada `v0`, naik menjadi `601` pada `v5`). Secara global pada `v0`, hanya `1.386` kejadian (`12,56%`) berketelitian `exact`, sedangkan `2.305` kejadian (`20,89%`) memiliki radius ketidakpastian `>= 25 km`, `542` (`4,91%`) bernilai `unknown`, dan `2` (`0,02%`) kosong. Ketimpangan antarnegara tampak mencolok: `US` mencatat rasio `exact` sebesar `31,58%` (`0,3158`) dan `>= 25 km` hanya `7,39%` (`0,0739`), sedangkan negara-negara Asia dengan korban tinggi justru memiliki ketelitian rendah, yakni `IN` (`exact 1,26%`, `>= 25 km 31,54%`), `PH` (`0,59%` vs `35,70%`), `NP` (`0,62%` vs `34,10%`), dan `CN` (`0,47%` vs `36,62%`). Pada `v5`, simulasi `R3` menggeser proporsi global menjadi `exact 13,45%` (`1.484`) dan `>= 25 km 20,72%` (`2.286`).

![Ketelitian Lokasi Spasial per Negara (B4)](../results/analitik/grafik/b4.png)

*Sumber: `results/analitik/b4.csv` dan `results/analitik/grafik/b4.png`. Batas: pemetaan risiko tingkat mikro (misalnya per desa) tidak dapat diandalkan pada negara dengan proporsi radius `>= 25 km` yang tinggi.*

---

## Bab 6. Evaluasi Kinerja Penyimpanan dan Pengujian Hipotesis (`H1` sampai `H5`)

### 6.1 Waktu Muat Awal dan Muat Ulang (`results/load.csv`)

Setiap pemuatan awal `v0` (Delta, Parquet, Redis) serta pemuatan akhir `v5` (Redis) dijalankan dalam tiga ulangan dari keadaan kosong.

| Skenario | Delta `v0` Median (dtk) | Parquet `v0` Median (dtk) | Redis `v0` Median (dtk) | Redis `v5` Median (dtk) | Throughput `S4` (baris/dtk) |
|---|---:|---:|---:|---:|---|
| `S1` (`11.033`) | `1,463` | `2,196` | `2,154` | `0,643` | Delta `S4`: `104.943` |
| `S2` (`110.330`) | `2,777` | `1,507` | `4,466` | `4,201` | Parquet `S4`: `124.788` |
| `S3` (`551.650`) | `6,584` | `5,054` | `20,471` | `19,543` | Redis `v5 S4`: `27.479` |
| `S4` (`1.103.300`) | `10,513` | `8,841` | `41,739` | `40,151` | Tiga ulangan Redis `S4 v5`: `47,291`, `40,151`, `39,636` dtk |

Pada `S4`, Parquet memuat lebih cepat daripada Delta (`8,841` dibanding `10,513` detik), sedangkan Redis membutuhkan ~`40` detik karena menulis `1,10 juta` hash detail kejadian beserta indeks agregasi melalui *pipeline* TCP.

### 6.2 Ukuran Penyimpanan dan Amplifikasi Versi (`results/ukuran.csv`)

| Skenario | Delta `v0` (MB) | Delta `r5` (MB / file) | Parquet `v0` (MB) | Parquet `r5` (MB / file) | Rasio Delta/Parquet `r5` | Redis `v0` (MB) | Redis `v5` (MB / kunci) |
|---|---:|---|---:|---|---:|---:|---|
| `S1` | `3,20` | `16,75` (`83` file) | `3,15` | `3,16` (`23` file) | `5,304x` | `8,17` | `7,91` (`11.451` kunci) |
| `S2` | `6,02` | `32,00` (`92` file) | `5,98` | `6,09` (`23` file) | `5,251x` | `70,00` | `71,57` (`110.752` kunci) |
| `S3` | `18,25` | `97,88` (`102` file) | `18,21` | `18,81` (`23` file) | `5,204x` | `358,89` | `352,13` (`552.074` kunci) |
| `S4` | `33,40` | `179,46` (`105` file) | `33,36` | `34,77` (`23` file) | `5,161x` | `717,21` | `719,50` (`1.103.724` kunci) |

*Catatan satuan: MB pada tabel ini memakai basis desimal (`10^6 byte`) sesuai kontrak `results/hipotesis.md`.* Pada `v0`, Delta dan Parquet berukuran hampir identik (`33,40` vs `33,36 MB` pada `S4`, kompresi ~`5,5%` dari CSV `610,60 MB`). Sesudah lima putaran revisi tanpa `VACUUM`, Delta membengkak `5,16` sampai `5,30` kali lebih besar dari Parquet karena seluruh berkas versi lama tetap disimpan demi fitur *time travel*. Redis memerlukan `719,50 MB` RAM pada `S4 v5` (`1,18x` ukuran CSV) karena struktur data dalam memori tidak dikompresi secara kolumnar.

### 6.3 Ringkasan Latensi Query (`Q1` sampai `Q4` dan `Q6`, `results/ringkasan.csv`)

Query benchmark terdiri atas `Q1` (pencarian satu kejadian menurut `event_id`), `Q2g` (top-10 korban global), `Q2n` (top-10 korban satu negara), `Q3` (agregasi tren tahunan untuk satu negara), `Q4` (pemindaian penuh agregasi `(tahun, landslide_category)` pada `v0` dan `v5`), serta `Q6` (audit selisih `v2` dibanding `v5`). Tabel berikut menyoroti nilai p50 pada skala tertinggi `S4` (seluruh `S1` sampai `S4` lengkap di Lampiran A):

| Query | Cache | Delta `S4` p50 (ms) | Parquet `S4` p50 (ms) | Redis `S4` p50 (ms) | Rasio Utama pada `S4` |
|---|---|---:|---:|---:|---|
| `Q1` (`v5`) | Hangat | `595,919` | `296,127` | `0,162` | Delta/Redis `3.679x`, Parquet/Redis `1.828x` |
| `Q2g` (`v5`) | Hangat | `475,768` | `264,495` | `0,161` | Delta/Redis `2.955x`, Parquet/Redis `1.643x` |
| `Q2n` (`v5`) | Hangat | `413,498` | `228,620` | `0,186` | Delta/Redis `2.223x`, Parquet/Redis `1.229x` |
| `Q3` (`v5`) | Hangat | `755,876` | `409,691` | `0,296` | Delta/Redis `2.554x`, Parquet/Redis `1.384x` |
| `Q4` (`v0`) | Hangat | `700,016` | `620,582` | n/a | Delta `+12,80%` di atas Parquet |
| `Q4` (`v5`) | Hangat | `717,942` | `395,172` | n/a | Delta `+81,68%` di atas Parquet |
| `Q6` (`v2` vs `v5`) | Hangat | `6.540,184` | `4.252,377` | n/a | Delta tanpa salinan, Parquet butuh salinan `33,30 MB` |
| `Q1` (`v5`) | Dingin | `7.048,853` | `1.404,766` | n/a | Biaya inisialisasi `_delta_log` sesi baru |
| `Q4` (`v5`) | Dingin | `10.668,737` | `3.966,177` | n/a | Delta `2,69x` waktu dingin Parquet |
| `Q6` (`v2` vs `v5`) | Dingin | `21.502,054` | `10.673,299` | n/a | Hasil identik: `selisih_korban = 48.288`, `baris_berubah = 169.516` |

### 6.4 Biaya Revisi `Q5` (`tersebar` dibanding `terkumpul`, `results/q5.csv`)

Pada `S4`, revisi `tersebar` (`R3` sampai `R5`) menyentuh seluruh `21` partisi tahun baik di Delta maupun Parquet (`file_ditambah = 21` untuk keduanya), dengan durasi Delta `11,422` sampai `12,593 detik` dibanding Parquet `6,853` sampai `10,583 detik`. Pada varian `terkumpul` (seluruh perubahan berada di partisi tunggal `tahun = 2010`), jumlah berkas baru turun drastis menjadi tepat `1` berkas di kedua penyimpanan (`file_ditambah = 1` vs `1`), dengan durasi `S4` Delta `4,151` sampai `4,673 detik` dibanding Parquet `1,245` sampai `1,683 detik`.

### 6.5 Penilaian Resmi Lima Hipotesis (`H1` sampai `H5`)

Seluruh ambang penilaian dikunci sebelum eksperimen dijalankan dan diverifikasi otomatis pada `results/hipotesis.md`:

| Hipotesis | Pernyataan Uji dan Ambang | Status | Bukti Kuantitatif dan Analisis Akar Penyebab |
|---|---|---|---|
| **H1** | Redis jauh lebih cepat dari Delta dan Parquet pada query penyajian `Q1`..`Q3`, dan rasio Spark/Redis meningkat dari `S1` ke `S4` | **Tidak didukung** | Syarat pertama terpenuhi: p50 hangat Redis `0,151` sampai `0,390 ms` vs Delta `354,435` sampai `755,876 ms` dan Parquet `200,409` sampai `409,691 ms` di seluruh `16` sel. Syarat kedua gagal: rasio Spark/Redis naik dari `S1` ke `S4` hanya pada `5` dari `8` pasangan (mis. `Q1` Delta `2.994x -> 3.679x`), tetapi turun pada `Q2n` Delta (`2.347x -> 2.223x`), `Q2n` Parquet (`1.327x -> 1.229x`), dan `Q3` Delta (`2.838x -> 2.554x`). Latensi Redis di bawah `0,4 ms` peka terhadap variasi kecil, sehingga rasio antarskenario ikut berubah walaupun Redis tetap tercepat |
| **H2** | Pemindaian analitik `Q4` hangat Delta memiliki selisih latensi `< 10%` terhadap Parquet | **Tidak didukung** | Pada seluruh `8` pasangan (`v0`/`v5` x `S1`..`S4`), p50 hangat Delta lebih lambat `12,80%` sampai `81,68%` dari Parquet (`0/8` memenuhi `< 10%`). Penyebab: pada ukuran data terkompresi ~`33 MB` (`S4`) yang dipindai hanya ~`365` sampai `621 ms`, biaya pembacaan dan resolusi snapshot `_delta_log` oleh Spark lokal menyumbang overhead tetap ratusan milidetik |
| **H3** | Pada revisi `terkumpul` (`S2`..`S4`, `R3`..`R5`), rasio `file_ditambah` Delta/Parquet `<= 0,5`, pada `tersebar` di `[0,8; 1,25]`, dan ukuran Delta `r5` lebih besar dari Parquet | **Tidak didukung** | Syarat `tersebar` (`rasio = 1,000`) dan pertumbuhan ukuran Delta `r5` (`5,16` sampai `5,25x` pada `S2` sampai `S4`) terpenuhi, tetapi syarat `terkumpul <= 0,5` gagal (`rasio = 1,000`, yaitu `1` vs `1` berkas). Penyebab: strategi *dynamic partition overwrite* pada Parquet juga hanya menulis ulang partisi `tahun = 2010` yang memang hanya terdiri atas satu berkas Snappy, sehingga Delta tidak memiliki keunggulan jumlah berkas pada partisi berfile tunggal |
| **H4** | Delta mengeksekusi *time travel* `Q6` (`v2` vs `v5`) tanpa salinan persiapan, sedangkan Parquet memerlukan salinan penuh tahap `r2` | **Didukung** | Seluruh `52` baris pengukuran Delta mencatat `persiapan_byte` kosong, sedangkan Parquet mencatat `persiapan_byte / byte_total(parquet, r2) == 1,000000` pada `S1` sampai `S4` (`3,16`, `5,97`, `18,18`, dan `33,30 MB`), dengan keluaran audit identik pada keempat skenario |
| **H5** | Redis layak secara biaya muat dan memori pada `S4 v5` (median muat `<= 600 detik` dan `used_memory < 10^9 byte`) | **Didukung** | Median waktu muat ulang `S4 v5` sebesar `40,151 detik` (`6,7%` dari batas) dan memori terpakai `719.499.256 byte` (`719,50 MB`, `72,0%` dari batas `1.000 MB`) |

### 6.6 Profil Konsumsi Sumber Daya Container (`results/docker_stats/`)

Pemantauan berkala pada seluruh `40` sesi benchmark (tanpa kontaminasi container `dashboard` yang dipastikan berhenti) menunjukkan puncak penggunaan sumber daya tetap aman di dalam batas seragam `4 GiB` RAM dan `2 CPU` per container:

- **`spark`:** puncak `207,41%` CPU (`~2,07` core sesaat pada batas `2 CPU`) dan `2.614,3 MiB` RAM (`63,8%` dari `4 GiB`).
- **`namenode`:** puncak `192,11%` CPU dan `1.078,3 MiB` RAM.
- **`datanode`:** puncak `35,40%` CPU dan `1.711,1 MiB` RAM.
- **`redis`:** puncak `179,08%` CPU (saat pemuatan) dan `950,7 MiB` RAM (`23,2%` dari `4 GiB`).

Sesi K1 tidak dipantau M1, sehingga puncak ini tidak mencakup beban konkurensi. Empat berkas M1 `Q5_terkumpul` terekam saat percobaan yang gagal, bukan saat pengukuran yang tercatat (`docs/bukti/uas/catatan-hasil-resmi.md`).

---

## Bab 7. Pengujian Ketahanan, Pemulihan, dan Konkurensi Banyak Klien

Selain lima hipotesis inti, proyek menjalankan tiga pengujian operasional lanjutan untuk mengevaluasi ketahanan terhadap kegagalan dan beban klien paralel.

### 7.1 Uji Atomisitas Kegagalan Penulisan (`results/gagal_tulis.md`)

Pada tabel uji sementara berskala `S2` (`110.330` baris), proses *append* kedua dijalankan lalu dihentikan paksa dengan `pkill -9` tepat sesudah berkas `part-` baru terdeteksi di HDFS (`job_selesai = False`).

| Penyimpanan | Baris Awal | Berkas `part-` Baru Sebelum Kill | Baris Terbaca Sesudah Kill | Kondisi Direktori dan Log Sesudah Kill |
|---|---:|---:|---:|---|
| Delta Lake | `110.330` | `38` | `110.330` | `total_part = 90` (`part_utama = 90`, dari `21` berkas awal), riwayat tetap `[(0, 'WRITE')]`. Berkas yatim diabaikan secara atomik oleh `_delta_log` |
| Parquet | `110.330` | `2` | `110.330` | `part_utama = 21`, `part_temporary = 0` sesudah pembersihan. Hadoop `FileOutputCommitter` v1 menampung berkas sementara di `_temporary/` sehingga tidak mencemari partisi aktif |

Temuan ini menunjukkan kedua penyimpanan menjaga keterbacaan `110.330` baris secara utuh pada skenario penghentian paksa tersebut, namun dengan mekanisme berbeda: Delta melalui komit atomik `_delta_log` (berkas yatim dibersihkan lewat `VACUUM` di masa depan), sedangkan Parquet mengandalkan direktori pementasan `_temporary/` milik `FileOutputCommitter` v1.

### 7.2 Uji Bangun Ulang dan Pemulihan Pasca-`SIGKILL` Redis (`results/pemulihan.csv`)

Pengujian mengukur dua skenario pemulihan Redis DB `3` pada `S1` sampai `S4` versi `v5` (DB `0` diverifikasi tetap tidak tersentuh): (1) membangun ulang seluruh kunci dari tabel Delta `v5` di HDFS, dan (2) menghentikan paksa proses Redis (`SIGKILL`) lalu mengukur waktu hingga `loading:0` dengan AOF `appendfsync everysec`.

| Skenario | Kunci Sesudah Bangun Ulang | Durasi Bangun Ulang (dtk) | Memori Bangun Ulang (MB) | Durasi Pulih `SIGKILL` (dtk) | Kunci Hilang Pasca-`SIGKILL` |
|---|---:|---:|---:|---:|---:|
| `S1` | `11.452` | `19,324` | `7,89` | `3,221` | `0` |
| `S2` | `110.753` | `23,260` | `71,52` | `4,193` | `0` |
| `S3` | `552.075` | `42,202` | `360,68` | `3,061` | `0` |
| `S4` | `1.103.725` | `66,469` | `718,64` | `4,702` | `0` |

*Batas interpretasi:* Hilangnya `0` kunci terjadi karena tidak ada penulisan baru dalam jendela `1 detik` sebelum `SIGKILL`. Dalam beban tulis aktif, `appendfsync everysec` tetap berpotensi kehilangan transaksi hingga satu detik terakhir.

### 7.3 Uji Konkurensi Banyak Klien (`results/konkurensi.csv`)

Beban baca serentak (`1`, `10`, dan `50` klien paralel selama ~`60 detik`) dijalankan pada `S4 v5` mencakup rotasi merata query `Q1`, `Q2g`, `Q2n`, dan `Q3` (dengan `spark.scheduler.mode = FAIR` untuk Delta dan Parquet). Seluruh pengujian mencatat `0` ketidakcocokan nilai hasil.

| Penyimpanan | Klien | Total QPS (4 Query) | `Q1` p50 (ms) | `Q2g` p50 (ms) | `Q2n` p50 (ms) | `Q3` p50 (ms) |
|---|---:|---:|---:|---:|---:|---:|
| Redis | `1` | `8.771,16` | `0,077` | `0,077` | `0,077` | `0,153` |
| Redis | `10` | `5.717,12` | `1,324` | `1,315` | `1,314` | `2,693` |
| Redis | `50` | `5.649,04` | `6,728` | `6,696` | `6,701` | `13,590` |
| Parquet (`FAIR`) | `1` | `3,85` | `176,309` | `191,435` | `189,156` | `356,964` |
| Parquet (`FAIR`) | `10` | `5,73` | `1.088,555` | `1.051,685` | `1.049,845` | `2.023,490` |
| Parquet (`FAIR`) | `50` | `6,08` | `7.077,749` | `6.235,566` | `6.565,015` | `12.361,108` |
| Delta (`FAIR`) | `1` | `2,15` | `335,863` | `360,707` | `336,356` | `675,019` |
| Delta (`FAIR`) | `10` | `2,84` | `2.923,153` | `2.951,399` | `2.962,606` | `5.607,501` |
| Delta (`FAIR`) | `50` | `2,84` | `13.819,734` | `13.950,702` | `14.399,022` | `26.782,077` |

Hasil ini mendukung alasan arsitektur berlapis: pada `50` klien simultan, Redis mempertahankan throughput `5.649,04 QPS` dengan latensi p50 di bawah `14 ms` (`930x` throughput Parquet dan `1.992x` throughput Delta), sementara Spark lokal mengalami antrean panjang dengan latensi p50 `6` hingga `27 detik`. Pada `50` klien, setiap klien Delta hanya menyelesaikan satu putaran empat query dalam `70,5 detik`, sehingga p50 per query lebih mencerminkan antrean daripada biaya query. Throughput Redis turun dari `8.771` ke `5.649 QPS` saat klien bertambah, dan penurunan ini lebih mungkin berasal dari klien Python yang berbagi satu proses daripada dari Redis.

---

## Bab 8. Perancangan, Implementasi, dan Verifikasi Dashboard Analitik

### 8.1 Prinsip Desain dan Kontrak Keamanan Data

Dashboard Streamlit (`dashboard/app.py` dan lima modul di `dashboard/halaman/`) dibangun dengan empat kontrak ketat:

1. **Hanya-baca Redis:** Seluruh modul dilarang mengimpor PySpark atau membaca HDFS maupun CSV secara langsung (diverifikasi secara otomatis oleh pemeriksaan statis impor).
2. **Pemilih versi eksplisit dan validasi sumber:** Sidebar memuat pemilih versi `v0` dan `v5` beserta keterangan sumber versi (`glc:current`). Bila parameter atau sumber versi tidak valid, halaman menampilkan peringatan terkendali tanpa menampilkan angka palsu.
3. **Kejujuran statistik:** Setiap halaman menampilkan keterangan bahwa ringkasan berasal dari hasil pemrosesan *batch* atas `11.033` baris asli (`is_synthetic = false`), serta membedakan nilai kosong (`Kosong` / `-`) dari angka `0`.
4. **Pemisahan batas revisi:** Halaman perbandingan versi memisahkan secara eksplisit antara inferensi spasial `R1`, normalisasi `R2`, dan simulasi `R3` sampai `R5`, serta menegaskan bukan A/B testing pengguna.

### 8.2 Lima Halaman Dashboard dan Verifikasi Visual

Seluruh halaman lolos `18` pengujian otomatis AppTest pada `v0` dan `v5` (termasuk pengujian parameter negara/tahun tidak valid) dan telah ditangkap serta diverifikasi tampilannya langsung dari container `dashboard` (`http://localhost:8501`).

1. **Halaman Ringkasan (`dashboard/halaman/ringkasan.py`):** Menampilkan KPI utama (`11.033` kejadian asli, `31.551` korban pada `v5`, `1.323` korban kosong, puncak `2010` dan `2013`), tren tahunan kejadian dan korban (`A1`), serta distribusi bulanan (`A2`).

![Tangkapan Layar Dashboard - Halaman Ringkasan](bukti/uas/dashboard/d1_ringkasan.png)

2. **Halaman Negara (`dashboard/halaman/negara.py`):** Menyajikan peringkat negara (`A3`), filter interaktif per negara (termasuk opsi `XX` Tanpa negara), tabel detail kejadian korban tertinggi per negara (`A4`), dan penanganan gagal terkendali untuk kode negara yang tidak dikenal.

![Tangkapan Layar Dashboard - Halaman Negara](bukti/uas/dashboard/d2_negara.png)

3. **Halaman Pola dan keterkaitan (`dashboard/halaman/pola.py`):** Menampilkan sebaran pemicu dan ukuran (`A5`) serta tabel keparahan rata-rata korban per pemicu (`B1`) lengkap dengan jumlah baris terisi, baris bernilai nol, dan baris kosong.

![Tangkapan Layar Dashboard - Halaman Pola dan keterkaitan](bukti/uas/dashboard/d3_pola.png)

4. **Halaman Pelaporan (`dashboard/halaman/pelaporan.py`):** Menyandingkan tren kejadian `2007` sampai `2017` dengan jumlah sumber berita berbeda (`B2`) serta ketimpangan ketelitian lokasi antarnegara (`B4`), disertai catatan batas non-kausalitas.

![Tangkapan Layar Dashboard - Halaman Pelaporan](bukti/uas/dashboard/d4_pelaporan.png)

5. **Halaman Versi data (`dashboard/halaman/versi.py`):** Menampilkan tabel perbandingan langsung `v0` dibanding `v5` (`B3`), total `3.056` baris unik berubah, rincian dampak `R1` sampai `R5`, dan catatan tegas batas inferensi serta simulasi.

![Tangkapan Layar Dashboard - Halaman Versi data](bukti/uas/dashboard/d5_versi.png)

---

## Bab 9. Peta Lifecycle Big Data (Sembilan Tahap) dan Skenario Pemanfaatan Aktual

### 9.1 Jejak Sembilan Tahap Lifecycle Big Data

| Tahap Lifecycle | Pelaksanaan Aktual dan Bukti Repositori | Status Saat Ini |
|---|---|---|
| 1. Evaluasi kasus bisnis | Perumusan kebutuhan pengguna, ukuran keberhasilan, kontrak hipotesis `H1` sampai `H5`, dan evaluasi hasil pada `results/hipotesis.md` | Terpenuhi di repo (menunggu tinjauan akhir peninjau manusia) |
| 2. Identifikasi data | Pencatatan sumber resmi NASA GLC, sitasi Kirschbaum et al. (2010, 2015), profil data, dan angka acuan pada `docs/data.md` | Sumber dan profil lengkap (verifikasi ulang ketentuan daring menunggu Data Collection Engineer) |
| 3. Akuisisi dan penyaringan | Verifikasi integritas arsip mentah (`SHA-256`), persistensi volume HDFS, serta penyalinan `S1` sampai `S4` ke HDFS dengan uji checksum negatif | Terpenuhi di repo (memakai snapshot lokal, bukan akuisisi baru) |
| 4. Ekstraksi | Pembacaan CSV multibaris terkontrol (`common/baca_csv.py`) dan pemuatan ke Delta `v0` serta Parquet `v0` dengan `exceptAll = 0/0` | Terpenuhi di repo |
| 5. Validasi dan pembersihan | Pembersihan skema `23` kolom, generator sintetis `S2` sampai `S4` (`seed 42`), dan lima putaran revisi deterministik `R1` sampai `R5` tanpa menimpa `v0` (`docs/hasil-revisi.md`) | Terpenuhi di repo |
| 6. Agregasi dan representasi | Perhitungan `11` tabel agregat (`analitik/agregat.py`), verifikasi independen (`analitik/cek_agregat.py`), bukti eksekusi paralel Spark (`docs/bukti/uas/pemrosesan_spark.log`), dan pemuatan serving layer Redis (`redis/muat_uas.py`) | Terpenuhi di repo |
| 7. Analisis | Interpretasi `A1` sampai `B4` pada `docs/analisis-uas.md`, ringkasan benchmark `results/ringkasan.csv`, penilaian `H1` sampai `H5` (`results/hipotesis.md`), serta uji gagal tulis, pemulihan, dan konkurensi | Terpenuhi di repo |
| 8. Visualisasi | Sembilan grafik statis PNG (`results/analitik/grafik/a1.png` sampai `b4.png`) dan lima halaman dashboard Streamlit hanya-baca Redis dengan `18` uji otomatis dan `5` tangkapan layar terverifikasi | Terpenuhi di repo (menunggu tinjauan manusia) |
| 9. Pemanfaatan hasil | Tiga skenario pemanfaatan aktual berbasis masukan, keluaran, dan batas kesimpulan nyata pada Subbab 9.2 (`docs/lifecycle-uas.md`) | Terdokumentasi (siap didemonstrasikan pada presentasi) |

### 9.2 Tiga Skenario Pemanfaatan Aktual

1. **Skenario 1: Peneliti menelusuri dampak revisi katalog dari `v0` ke `v5`.** Menggunakan halaman **Versi data** dan tabel `results/analitik/b3.csv`, peneliti langsung mengetahui bahwa `3.056` baris unik berubah, `XX` menyusut dari `1.562` menjadi `54` (`-1.508` dari `R1`), `90` penanda `test` terhapus (`R2`), serta total korban naik `+490` akibat simulasi `R4`. Melalui `Q6` pada Delta Lake, perbandingan historis `v2` dibanding `v5` (`selisih_korban = 490`, `baris_berubah = 1.697` pada `S1`) dapat diaudit tanpa menyiapkan salinan manual.
2. **Skenario 2: Pengguna membaca tren kejadian tercatat bersama cakupan sumber berita.** Melalui halaman **Ringkasan** dan **Pelaporan** (`results/analitik/a1.csv`, `b2.csv`), pengguna melihat `10.988` kejadian pada `2007` sampai `2017` berdampingan dengan pertumbuhan sumber berita unik dari `230` (`2007`) ke `605` (`2010`) dan `700` (`2017`). Konteks ini mencegah pengguna menarik kesimpulan keliru bahwa lonjakan laporan pada `2010` semata-mata berarti bencana fisik berlipat ganda.
3. **Skenario 3: Pengembang memilih arsitektur penyimpanan berdasarkan bukti empiris.** Mengacu pada `H1` sampai `H5` dan uji konkurensi/pemulihan, pengembang memperoleh dasar kuantitatif yang jelas: gunakan **Redis** sebagai lapisan penyajian interaktif (`0,15` sampai `0,39 ms`, `5.649 QPS` pada `50` klien, pulih `SIGKILL` dalam `< 5 detik`, dibangun ulang dalam `66,5 detik` pada `S4`) dan **Delta Lake** sebagai sumber kebenaran berversi bila audit historis dan *time travel* (`H4`) diprioritaskan, dengan kesadaran penuh terhadap konsekuensi overhead scan `Q4` (`H2`) dan pertumbuhan ruang simpan `5,16` sampai `5,30x` sebelum `VACUUM` (`H3`). Bila kebutuhan hanyalah pemindaian statis tanpa riwayat versi, **Parquet** tetap lebih cepat dan hemat ruang.

---

## Bab 10. Tata Kelola, Provenance, Risiko, dan Keterbatasan

### 10.1 Jejak Provenance Data

Setiap artefak hasil dapat ditelusuri mundur hingga arsip sumber melalui rantai metadata eksplisit:

`Raw CSV (SHA-256 2c489889...b04)` -> `CSV Bersih S1 (23 kolom, 11.033 baris)` -> `Skala Sintetis S2..S4 (seed 42, is_synthetic, source_event_id)` -> `Tabel Koreksi R1..R5 (haversine <= 100 km / xxhash64 deterministik)` -> `Delta v0..v5 & Parquet v5 (+ salinan v2)` -> `Agregat results/analitik/*.csv (is_synthetic = false)` -> `Redis DB 3 (v0, v5, selisih)` -> `Dashboard Streamlit`.

Data mentah (`data/raw/`), data hasil pembesaran (`data/generated/`), cache, dan kredensial tidak disertakan ke dalam paket pengumpulan akhir karena paket merujuk pada checksum dan skrip reproduksi.

### 10.2 Keterbatasan Teknis, Keamanan, dan Akses

1. **Testbed satu host dan replikasi tunggal:** Hadoop berjalan dengan `1` NameNode, `1` DataNode, dan faktor replikasi `1`, sedangkan Spark berjalan pada `local[*]` dengan `2 CPU`. Volume Docker mempertahankan data antar-restart container, tetapi tidak membuktikan ketahanan terhadap kerusakan disk fisik atau toleransi kegagalan klaster produksi banyak node.
2. **Batas keamanan dan pemisahan Redis:** Docker Compose memetakan port host HDFS UI (`9870`), Redis (`6379`), Spark UI (`4040`), dan dashboard (`8501`) untuk kebutuhan demo lokal. Pemisahan nomor database Redis (DB `0` dan DB `3`) **hanya memisahkan *keyspace*, bukan mekanisme kontrol akses atau otorisasi pengguna**. Sebelum sistem dipublikasikan di luar lingkungan lokal, diperlukan audit pengikatan antarmuka jaringan (*localhost binding*), autentikasi/ACL Redis, dan pengaturan firewall.
3. **Batas metodologis data:** Pembesaran `S2` sampai `S4` bersifat sintetis, `R1` merupakan inferensi jarak `<= 100 km` yang rawan ketidakpastian di wilayah perbatasan, dan `R3` sampai `R5` merupakan simulasi. Tidak ada pemrosesan aliran *realtime* dan tidak ada uji kegunaan pada pengguna akhir.

### 10.3 Pekerjaan Penutupan yang Menunggu Verifikasi Manusia

Sesuai prinsip pelaporan jujur, status berikut masih menunggu tindakan langsung anggota kelompok sebelum pengumpulan final:

- Pemeriksaan ulang ketentuan penggunaan (*terms of use*) pada laman daring NASA GLC oleh Data Collection Engineer beserta pencatatan tanggal pemeriksaan.
- Tinjauan teks, grafik, tangkapan layar, dan kesimpulan laporan oleh peninjau manusia.
- Render dokumen laporan versi ringkas (`docs/laporan-uas-ringkas.md`) ke format PDF dan verifikasi aktual bahwa jumlah halaman cetak termasuk cover tidak melampaui `10` halaman.
- Penyusunan slide, rekaman video demo, serta latihan presentasi berdurasi `10` menit. Uji reproduksi `README.md` dari clone bersih sudah dijalankan pada 23 November 2026 dan menjadi sumber angka laporan ini (`docs/bukti/uas/catatan-hasil-resmi.md`).

---

## Bab 11. Kesimpulan dan Rekomendasi

### 11.1 Kesimpulan

1. Sistem Big Data *batch* ujung ke ujung untuk NASA Global Landslide Catalog berhasil dibangun dan diverifikasi lintas empat skala (`11.033` hingga `1.103.300` baris) serta enam keadaan versi (`v0` sampai `v5`) dengan konsistensi angka penuh (`exceptAll = 0`) antara sumber CSV, Delta Lake, Parquet, Redis, dan lima halaman dashboard.
2. Secara analitik, kejadian longsor tercatat sangat didominasi pemicu hujan (`77,8%` pada `v0`), memuncak pada bulan Juni sampai Agustus, serta memiliki sebaran korban ekstrem yang menceng (`3` kejadian teratas menyumbang `28,5%` korban). Namun, dinamika tahunan `2007` sampai `2017` sangat terkait dengan pertumbuhan jumlah sumber berita (`230` ke `700` sumber), dan ketelitian lokasi masih timpang tajam antarnegara (`US 31,58% exact` dibanding `< 1,3%` pada `IN`, `PH`, `NP`, dan `CN`).
3. Secara arsitektur, pengujian lima hipotesis menunjukkan bahwa tidak ada satu penyimpanan tunggal yang unggul di semua dimensi: **Redis** unggul jelas sebagai lapisan penyajian interaktif dan konkurensi tinggi (`0,15` sampai `0,39 ms`, `5.649 QPS` pada `50` klien, `H5` didukung), walaupun `H1` tidak didukung karena rasio keunggulannya tidak selalu membesar dari `S1` ke `S4`, **Delta Lake** unggul untuk audit versi dan *time travel* tanpa salinan manual (`H4` didukung), sedangkan **Parquet** tetap lebih cepat pada pemindaian statis `Q4` (`H2` tidak didukung) dan jauh lebih hemat ruang simpan dibanding Delta tanpa `VACUUM` (`H3` tidak didukung).

### 11.2 Rekomendasi Teknis

- **Terapkan arsitektur hibrida Delta Lake + Redis** untuk sistem katalog publik yang sering mengalami revisi sekaligus melayani dashboard banyak pengguna: Delta menjadi *system of record* berversi di HDFS, sedangkan Redis menyimpan ringkasan dua titik acuan (`v0` dan `v5`) atau versi aktif saja.
- **Jadwalkan kebijakan retensi dan `VACUUM` berkala pada Delta Lake** sesuai jendela audit yang dibutuhkan agar amplifikasi ruang simpan `> 5x` tidak terus menumpuk pada beban revisi berulang.
- **Sajikan metrik kualitas data secara permanen di samping angka utama** (jumlah baris kosong, jumlah sumber berita, serta proporsi akurasi lokasi) agar pembuat keputusan tidak keliru mengartikan perubahan pelaporan sebagai perubahan kejadian fisik.

---

## Daftar Pustaka dan Sumber Bukti Repositori

### Pustaka Ilmiah dan Dataset

1. Kirschbaum, D. B., Adler, R., Hong, Y., Hill, S., & Lerner-Lam, A. (2010). A global landslide catalog for hazard applications: method, results, and limitations. *Natural Hazards*, 52(3), 561–575.
2. Kirschbaum, D., Stanley, T., & Zhou, Y. (2015). Spatial and temporal analysis of a global landslide catalog. *Geomorphology*, 249, 4–15.
3. NASA Goddard Space Flight Center. *Global Landslide Catalog Export*. Diakses dan diunduh 28 Oktober 2026 dari https://data.nasa.gov/dataset/global-landslide-catalog-export.

### Indeks Berkas Bukti Utama di Repositori

| Kelompok Bukti | Lokasi Berkas di Repositori |
|---|---|
| Profil data, testbed, dan versi | `docs/data.md`, `docs/mesin.md`, `docs/versi.md`, `docs/hasil-revisi.md` |
| Analitik domain dan grafik | `docs/analisis-uas.md`, `results/analitik/*.csv` (11 tabel), `results/analitik/grafik/a1.png` sampai `b4.png` (9 grafik) |
| Bukti pemrosesan paralel Spark | `docs/bukti/uas/pemrosesan_spark.log`, `docs/bukti/uas/pemrosesan/q4_s4_delta_v0_{explain.txt,jobs.json,stages.json}` |
| Hasil benchmark dan hipotesis | `results/load.csv`, `results/ukuran.csv`, `results/q1_q3.csv`, `results/q4.csv`, `results/q5.csv`, `results/q6.csv`, `results/ringkasan.csv`, `results/hipotesis.md`, `results/docker_stats/*.csv` (40 sesi) |
| Uji ketahanan, pemulihan, dan konkurensi | `results/gagal_tulis.md`, `results/pemulihan.csv`, `results/konkurensi.csv` |
| Dashboard dan tangkapan layar | `dashboard/app.py`, `dashboard/halaman/*.py`, `docs/bukti/uas/dashboard/d1_ringkasan.png` sampai `d5_versi.png` |
| Lifecycle dan reproduksibilitas | `docs/lifecycle-uas.md`, `docs/lampiran-penelusuran-uas.md`, `README.md` |

---

## Lampiran A. Ringkasan Latensi Query (`Q1`, `Q2g`, `Q2n`, `Q3`, `Q4`, `Q6`) pada `S1` sampai `S4`

Seluruh nilai diambil langsung dari `results/ringkasan.csv` (`n = 10` untuk hangat, `n = 3` untuk dingin).

### A.1 Latensi Hangat (`p50` dalam ms) untuk `Q1`, `Q2g`, `Q2n`, `Q3` (`v5`)

| Query | Skenario | Delta p50 (ms) | Parquet p50 (ms) | Redis p50 (ms) | Rasio Delta/Redis | Rasio Parquet/Redis |
|---|---|---:|---:|---:|---:|---:|
| `Q1` | `S1` | `493,954` | `239,423` | `0,165` | `2.994x` | `1.451x` |
| `Q1` | `S2` | `582,240` | `304,724` | `0,274` | `2.125x` | `1.112x` |
| `Q1` | `S3` | `611,530` | `292,282` | `0,240` | `2.548x` | `1.218x` |
| `Q1` | `S4` | `595,919` | `296,127` | `0,162` | `3.679x` | `1.828x` |
| `Q2g` | `S1` | `469,822` | `217,692` | `0,182` | `2.581x` | `1.196x` |
| `Q2g` | `S2` | `458,299` | `209,810` | `0,306` | `1.498x` | `686x` |
| `Q2g` | `S3` | `440,322` | `255,492` | `0,214` | `2.058x` | `1.194x` |
| `Q2g` | `S4` | `475,768` | `264,495` | `0,161` | `2.955x` | `1.643x` |
| `Q2n` | `S1` | `354,435` | `200,409` | `0,151` | `2.347x` | `1.327x` |
| `Q2n` | `S2` | `383,595` | `207,144` | `0,213` | `1.801x` | `973x` |
| `Q2n` | `S3` | `364,409` | `219,022` | `0,222` | `1.641x` | `987x` |
| `Q2n` | `S4` | `413,498` | `228,620` | `0,186` | `2.223x` | `1.229x` |
| `Q3` | `S1` | `735,047` | `329,530` | `0,259` | `2.838x` | `1.272x` |
| `Q3` | `S2` | `703,088` | `340,016` | `0,318` | `2.211x` | `1.069x` |
| `Q3` | `S3` | `749,613` | `393,432` | `0,390` | `1.922x` | `1.009x` |
| `Q3` | `S4` | `755,876` | `409,691` | `0,296` | `2.554x` | `1.384x` |

### A.2 Latensi `Q4` (`v0` dan `v5`) dan `Q6` (`v2` dibanding `v5`) Hangat dan Dingin (`p50` dalam ms)

| Query & Versi | Skenario | Delta Hangat (ms) | Parquet Hangat (ms) | Selisih Hangat Delta vs Parquet | Delta Dingin (ms) | Parquet Dingin (ms) |
|---|---|---:|---:|---:|---:|---:|
| `Q4 v0` | `S1` | `740,164` | `440,272` | `+68,12%` | `10.770,505` | `3.879,909` |
| `Q4 v0` | `S2` | `667,476` | `380,768` | `+75,30%` | `10.279,060` | `3.668,606` |
| `Q4 v0` | `S3` | `678,603` | `455,688` | `+48,92%` | `11.868,923` | `3.947,512` |
| `Q4 v0` | `S4` | `700,016` | `620,582` | `+12,80%` | `11.382,477` | `4.088,707` |
| `Q4 v5` | `S1` | `644,784` | `364,829` | `+76,74%` | `10.193,625` | `3.493,199` |
| `Q4 v5` | `S2` | `630,665` | `375,434` | `+67,98%` | `10.306,557` | `3.701,029` |
| `Q4 v5` | `S3` | `648,695` | `419,149` | `+54,76%` | `10.300,223` | `3.913,283` |
| `Q4 v5` | `S4` | `717,942` | `395,172` | `+81,68%` | `10.668,737` | `3.966,177` |
| `Q6 v2 vs v5` | `S1` | `3.019,985` | `1.018,138` | `+196,62%` | `15.849,390` | `5.387,859` |
| `Q6 v2 vs v5` | `S2` | `3.416,171` | `1.211,381` | `+182,01%` | `17.387,880` | `5.770,912` |
| `Q6 v2 vs v5` | `S3` | `4.629,051` | `2.518,420` | `+83,81%` | `19.124,847` | `7.587,825` |
| `Q6 v2 vs v5` | `S4` | `6.540,184` | `4.252,377` | `+53,80%` | `21.502,054` | `10.673,299` |

---

## Lampiran B. Biaya Revisi `Q5` (`tersebar` dan `terkumpul`) pada `S4` serta Pertumbuhan Ukuran Delta

Sumber: `results/q5.csv` dan `results/ukuran.csv`.

| Putaran & Varian (`S4`) | Baris Koreksi | File Ditambah (Delta / Parquet) | Durasi Delta (dtk) | Durasi Parquet (dtk) | Ukuran Delta Kumulatif `S4` (MB) | Ukuran Parquet `S4` (MB) |
|---|---:|---|---:|---:|---:|---:|
| `R1 tersebar` | `150.800` | `7 / 7` | `15,991` | `7,638` | `56,38` (`30` file) | `33,30` (`23` file) |
| `R2 tersebar` | `9.000` | `8 / 8` | `10,247` | `3,750` | `77,52` (`39` file) | `33,30` (`23` file) |
| `R3 tersebar` | `11.033` | `21 / 21` | `12,593` | `10,583` | `110,92` (`61` file) | `33,39` (`23` file) |
| `R4 tersebar` | `55.165` | `21 / 21` | `11,422` | `8,382` | `144,85` (`83` file) | `34,09` (`23` file) |
| `R5 tersebar` | `110.330` | `21 / 21` | `12,078` | `6,853` | `179,46` (`105` file) | `34,77` (`23` file) |
| `R3 terkumpul (2010)` | `11.033` | `1 / 1` | `4,479` | `1,683` | n/a (tabel uji terpisah) | n/a (tabel uji terpisah) |
| `R4 terkumpul (2010)` | `55.165` | `1 / 1` | `4,151` | `1,636` | n/a (tabel uji terpisah) | n/a (tabel uji terpisah) |
| `R5 terkumpul (2010)` | `110.330` | `1 / 1` | `4,673` | `1,245` | n/a (tabel uji terpisah) | n/a (tabel uji terpisah) |

---

## Lampiran C. Contoh Baris Revisi `R1` sampai `R5` pada `S1` dan Puncak Sumber Daya Container

### C.1 Contoh Perubahan Baris Aktual (`S1`, `docs/hasil-revisi.md`)

| Putaran | Contoh `event_id` (`tahun`) | Nilai Sebelum (`v0`) | Nilai Sesudah Revisi |
|---|---|---|---|
| `R1` (inferensi 100 km) | `7117` (`2015`), `7693` (`2015`), `7696` (`2015`) | `country_code = null`, `country_name = null` | `BR / Brazil`, `VN / Vietnam`, `BT / Bhutan` |
| `R2` (normalisasi penanda) | `13` (`2007`), `27` (`2007`), `39` (`2007`) | `event_import_source = test` | `event_import_source = glc` |
| `R3` (simulasi 1%) | `80` (`2007`), `224` (`2007`), `375` (`2007`) | `(28.9973, 101.5333, 10km)` dsb. | `(28.9983, 101.5343, exact)` dsb. |
| `R4` (simulasi 5%) | `2` (`2007`), `6` (`2007`), `24` (`2007`) | `fatality_count = null, 13, null` | `fatality_count = 0, 14, 0` (`injury_count: null -> 0`) |
| `R5` (simulasi 10%) | `4` (`2007`), `11` (`2007`), `14` (`2007`) | `(rain, medium)`, `(downpour, medium)`, `(rain, medium)` | `(unknown, unknown)` |

### C.2 Puncak Penggunaan CPU dan Memori Container (`results/docker_stats/`, `40` Sesi)

| Layanan Container | Batas Ditetapkan | Puncak CPU (%) | Puncak RAM (MiB) | Kontaminasi Dashboard |
|---|---|---:|---:|---|
| `spark` | `2 CPU`, `4 GiB` | `207,41%` | `2.614,3` | `0` sampel |
| `namenode` | `2 CPU`, `4 GiB` | `192,11%` | `1.078,3` | `0` sampel |
| `redis` | `2 CPU`, `4 GiB` | `179,08%` | `950,7` | `0` sampel |
| `datanode` | `2 CPU`, `4 GiB` | `35,40%` | `1.711,1` | `0` sampel |
