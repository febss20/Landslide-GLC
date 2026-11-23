# Laporan Utama Proyek Big Data

## Studi Kasus 1: Analisis Katalog Longsor Global NASA (GLC) dan Evaluasi Arsitektur Penyimpanan Berversi (Delta Lake, Parquet, dan Redis)

| Atribut | Keterangan |
|---|---|
| Mata Kuliah / Kelas | Big Data / Kelas D (Kelompok 5) |
| Anggota dan Peran | Alif Rasyid Febriansyah (Project Lead dan QA), Gussairi (Data Collection Engineer), alvinrahman79 (Storage Engineer A: Redis), dhimas-ananda (Storage Engineer B: Delta Lake & Parquet), Helmi Shidqi (Performance Analyst) |
| Jenis & Versi Dokumen | Laporan Utama (Target Maksimal 10 Halaman Termasuk Sampul, Wajib Diverifikasi pada PDF Hasil Render) / Draf 1.1 (23 November 2026) |
| Dokumen Arsip Lengkap | `docs/laporan-uas-lengkap.md` (memuat seluruh 9 grafik, 5 tangkapan layar, dan tabel lampiran `S1` sampai `S4`) |

### Ringkasan Eksekutif

Proyek ini membangun dan mengevaluasi alur pemrosesan *batch* Big Data untuk **NASA Global Landslide Catalog (GLC)** (`11.033` kejadian asli `1988` sampai `2017`) yang diperbesar secara sintetis hingga `100x` (`1.103.300` baris, `610,60 MB` CSV) pada testbed Docker satu host berbatas seragam `4 GB` RAM dan `2 CPU` per layanan (HDFS `3.3.6`, Spark `3.5.3`, Delta Lake `3.2.1`, Parquet Snappy, Redis `7.4.12`, Streamlit `1.67.0`).

- **Analitik Domain (`A1`..`B4`, `v0` dibanding `v5`):** Curah hujan memicu `77,8%` kejadian (`8.581` pada `v0`), dengan puncak kejadian pada `2010` (`1.536`) dan korban pada `2013` (`6.361` `v0` / `6.397` `v5`). Tren `2007`..`2017` bergerak seiring kenaikan sumber berita unik (`230 -> 700` sumber), menandakan bias cakupan pelaporan. Lima revisi (`R1`..`R5`) mengubah `3.056` baris unik (`27,7%`), menurunkan `XX` dari `1.562 -> 54` (`-1.508`), menghapus `90` penanda `test`, serta menaikkan total korban `31.061 -> 31.551` (`+490` simulasi `R4`).
- **Pengujian Hipotesis (`H1`..`H5`):** Dua **Didukung** (`H4` Delta *time travel* `v2` vs `v5` tanpa salinan persiapan sedangkan Parquet perlu salinan penuh `r2`, dan `H5` muat Redis `S4 v5` `40,151 detik` dengan RAM `719,50 MB`). Tiga **Tidak didukung**. `H1` gagal pada syarat kedua: Redis `0,151..0,390 ms` ribuan kali lebih cepat dari Spark pada `16` dari `16` pasangan, tetapi rasio Spark/Redis hanya naik dari `S1` ke `S4` pada `5` dari `8` pasangan. `H2` `Q4` hangat Delta `12,80%..81,68%` lebih lambat dari Parquet akibat overhead `_delta_log`. `H3` `terkumpul` menghasilkan rasio berkas `1,000` karena Parquet juga hanya menulis ulang satu partisi `tahun = 2010`, sementara ukuran Delta `r5` membengkak `5,16..5,25x`.
- **Ketahanan, Konkurensi, dan Dashboard:** Delta dan Parquet mempertahankan `110.330` baris utuh pasca-`pkill -9` (`S2`). Redis AOF pulih dari `SIGKILL` dalam `3,061..4,702 detik` (`0` kunci hilang), dibangun ulang dalam `66,469 detik` (`S4`), dan melayani `5.649,04 QPS` pada `50` klien paralel dibanding Parquet (`6,08 QPS`) dan Delta (`2,84 QPS`). Lima halaman dashboard hanya-baca Redis lulus `18` uji otomatis dan terverifikasi visual.

---

## 1. Kasus Bisnis, Pengguna, dan Ukuran Keberhasilan

Katalog bencana publik terus mengalami revisi kualitas data, sehingga sistem harus menjaga jejak versi sebelum-sesudah revisi sekaligus menyajikan dashboard cepat tanpa memindai tabel besar tiap interaksi. Pengguna meliputi **peneliti kebencanaan** (audit `v0` vs `v5`), **pengguna dashboard** (eksplorasi terfilter), dan **pengembang** (pemilihan arsitektur berbasis benchmark).

| Kebutuhan | Ukuran Keberhasilan yang Diperiksa | Batas Interpretasi |
|---|---|---|
| Hasil dapat dipercaya | Kecocokan keluaran Spark (`analitik/agregat.py`) terhadap pemeriksa independen CSV mentah dan `exceptAll = 0` antarpenyimpanan | Bukan bukti bahwa seluruh laporan lapangan di katalog NASA bebas kekeliruan |
| Perubahan terlacak | Riwayat Delta `v0`..`v5`, aturan deterministik `R1`..`R5` (`docs/hasil-revisi.md`), serta selisih `B3` dan `Q6` cocok penuh | `R1` adalah inferensi jarak `<= 100 km`, sedangkan `R3`..`R5` adalah simulasi |
| Kinerja & biaya terukur | Penilaian `H1`..`H5` dengan ambang terkunci (`results/hipotesis.md`) plus uji gagal tulis, pemulihan, dan konkurensi | Berlaku pada testbed satu host Docker `4 GB` RAM dan `2 CPU` per layanan (`docs/mesin.md`) |
| Ringkasan siap pakai | Lima halaman dashboard hanya-baca Redis menampilkan angka identik dengan agregat, lulus `18` uji otomatis dan cek visual | Tidak dilakukan studi pengguna lapangan atau pengukuran penghematan waktu kerja |

---

## 2. Data, Analisis 5V, Skala Sintetis, dan Desain Revisi

Dataset bersumber dari **NASA Global Landslide Catalog Export** (NASA Goddard Space Flight Center, diunduh `28 Okt 2026`, `docs/data.md`, sitasi Kirschbaum et al., 2010 dan 2015). Arsip mentah (`8.479.717 byte`, SHA-256 `2c489889...b04`) memiliki `11.060` baris fisik dengan tepat `11.033` kejadian (`7` record multibaris ditangani `common/baca_csv.py`). Pembersihan menghasilkan `23` kolom terketik (`21` tahun `1988`..`2017`, `is_synthetic`, `source_event_id`) sambil mempertahankan nilai kosong sebagai `null`.

| 5V | Realisasi Aktual Proyek | Batas Klaim |
|---|---|---|
| **Volume** | `S1` `11.033` baris (`6,06 MB`) diperbesar deterministik (`seed 42`) ke `S2` (`110.330`), `S3` (`551.650`), `S4` (`1.103.300` baris, `610,60 MB`) | `S2`..`S4` sintetis untuk uji beban, bukan kejadian nyata. Analitik `A1`..`B4` hanya memakai `is_synthetic = false` |
| **Velocity** | Pemrosesan *batch* snapshot CSV dan lima revisi `R1`..`R5`, disajikan lewat Redis (`0,15..0,39 ms`) | Tidak ada ingest aliran *realtime* atau *streaming* |
| **Variety** | Tabular CSV (waktu UTC, koordinat, kategori, pemicu, korban, `7` teks multibaris) | Tidak mengolah data tidak terstruktur multimedia berskala besar |
| **Veracity** | Pelacakan eksplisit `1.385` korban kosong (`v0`), `1.562` negara kosong, `90` penanda `test`, akurasi `B4`, dan bias sumber `B2` | Inferensi `R1` bukan verifikasi lapangan NASA. Kosong selalu dibedakan dari nol |
| **Value** | Audit revisi `v0`..`v5`, konteks tren terhadap sumber berita, dan trade-off Delta, Parquet, Redis | Manfaat operasional lapangan dan peringatan dini tidak diuji |

**Lima Putaran Revisi (`docs/hasil-revisi.md`, kolom saling lepas, varian `tersebar` dan `terkumpul` `tahun = 2010` untuk `R3`..`R5`):** **`R1`** (inferensi spasial `<= 100 km`, `S1 = 1.508`, `S4 = 150.800`, sisa `54` kosong di `S1`), **`R2`** (normalisasi `event_import_source` `test -> glc`, `S1 = 90`, `S4 = 9.000`), serta simulasi deterministik `xxhash64` **`R3`** (`1%`, geser koordinat `0,001` dan akurasi `exact`, `S1 = 110`), **`R4`** (`5%`, `fatality/injury +1` atau `null -> 0`, `S1 = 552`), dan **`R5`** (`10%`, pemicu/ukuran ke `unknown` atau `rain`/`medium`, `S1 = 1.103`). Nilai `R3`..`R5` bukan koreksi nyata.

---

## 3. Arsitektur Penyimpanan, Testbed, dan Peran Versi

```mermaid
flowchart LR
    RAW["CSV Mentah\n11.033 baris"] --> PREP["Bersih & Skala\nS1..S4"] --> HDFS["HDFS 3.3.6\nCSV & Koreksi R1..R5"]
    HDFS --> DELTA["Delta Lake 3.2.1\nRiwayat penuh v0..v5"]
    HDFS --> PARQ["Parquet Snappy\nKeadaan v5 + salinan v2"]
    DELTA --> SPARK["Spark 3.5.3 local[*]\nAgregasi & Benchmark"]
    PARQ --> SPARK
    SPARK --> REDIS["Redis 7.4.12 (AOF)\nServing: v0, v5 & selisih"] --> DASH["Streamlit 1.67.0\n5 Halaman Hanya-Baca"]
```

**Pemisahan Peran Versi:** **Delta Lake** menyimpan riwayat penuh `v0`..`v5` (1 `WRITE` + 5 `MERGE` tanpa `VACUUM`, `21` partisi tahun) untuk biaya revisi (`Q5`) dan *time travel* (`Q6`: `v2` vs `v5`). **Parquet** menyimpan keadaan terbaru (`v5`) ditambah salinan manual `parquet_salinan_v2` sesudah `R2`. **Redis dan dashboard** hanya menyimpan dua titik acuan (`v0` pra-revisi dan `v5` pasca-revisi, plus `glc:selisih:v0:v5` dan `glc:current = 5`) agar perbandingan awal-akhir instan tanpa melipatgandakan konsumsi RAM `6x`.

| Lapisan Testbed | Spesifikasi Terkunci (`docs/mesin.md`, `docs/versi.md`) |
|---|---|
| Host & Docker | ASUS TUF Dash F15 FX517ZC, Intel Core i5-12450H (8 core/12 thread), RAM `31,6 GiB`, Windows 11, Docker Engine `29.1.3` (VM `12` CPU / `15,4 GiB`) |
| Batas & Stack | Seragam `4 GB` RAM & `2 CPU` per container (`dashboard` mati saat benchmark). Hadoop `3.3.6` (1 NameNode, 1 DataNode, replikasi `1`), PySpark `3.5.3` (`local[*]`, `driver 2g`, `shuffle 8`, `UTC`), `delta-spark 3.2.1`, OpenJDK `17.0.21`, Redis `7.4.12` (`AOF everysec`), Python `3.11.18`, Streamlit `1.67.0` |

Alur reproduksi lengkap dari nol tercatat pada `README.md` (menyalakan empat layanan inti, pembersihan dan pembesaran `S1`..`S4`, muat HDFS/Delta/Parquet/Redis, agregasi, benchmark, dan validasi `python benchmark/periksa_uas.py`).

---

## 4. Pemrosesan Batch dan Bukti Eksekusi Paralel Apache Spark

Sebelas tabel agregat (`results/analitik/*.csv`, filter `is_synthetic = false`) lolos verifikasi dua lapis (`analitik/cek_agregat.py`): cocok penuh terhadap pemeriksa independen Python dari CSV mentah (`v0`) dan identik antara Delta Lake dan Parquet (`0` selisih pada `v0` dan `v5`). Eksekusi paralel nyata Spark dibuktikan pada query `Q4` atas `S4` Delta `v0` (`1.103.300` baris -> `112` grup, korban `3.106.100`, durasi `1.632,292 ms`, artefak `docs/bukti/uas/pemrosesan_spark.log` dan `docs/bukti/uas/pemrosesan/`):

- **Konfigurasi efektif:** `master = local[*]`, `defaultParallelism = 2`, `partisi_input = 2`, `shuffle_partitions = 8`, `adaptive.enabled = true`, `UTC`.
- **Rencana fisik (`explain.txt`):** `Scan parquet` (3 kolom: `landslide_category`, `fatality_count`, `tahun`) -> `HashAggregate` parsial -> `Exchange hashpartitioning(8)` -> `HashAggregate` final -> `AdaptiveSparkPlan`.
- **Eksekusi stage/task (`jobs.json`, `stages.json`):** `16` stage (`206` task tuntas). Stage utama (`stage id = 13`) menjalankan `2` task bersamaan membaca `1.103.300` record dan menulis `112` record *shuffle* ke stage final (`stage id = 15`), dengan puncak `4` task bersamaan lintas stage. **Batas:** paralelisme *multi-thread* pada satu host (`local[*]`), bukan klaster *multi-node*.

---

## 5. Hasil Analitik Domain (`A1` sampai `B4`) dan Dampak Revisi (`v0` dibanding `v5`)

Seluruh angka berbasis `11.033` kejadian asli (`docs/analisis-uas.md`, `results/analitik/*.csv`):

| Kode | Fokus | Temuan Kunci `v0` | Dampak `v5` dan Batas Interpretasi |
|---|---|---|---|
| `A1` | Tren tahunan | `21` tahun (`1988`..`2017`, hanya `45` pra-`2007`), puncak kejadian `2010` (`1.536`), korban `2013` (`6.361`), total korban `31.061` | Total korban `31.551` (`+490`, `2013` jadi `6.397` oleh simulasi `R4`). Tren dipengaruhi cakupan media |
| `A2` | Musiman bulanan | Tertinggi `Juli (1.294)`, `Agustus (1.149)`, `Juni (988)`, terendah `November (643)`, `Oktober (736)`, `Mei (796)` | Total bulanan identik (`v0 = v5`), pasangan `(bulan, negara)` naik `754 -> 787` (`R1`). Mencampur belahan utara dan selatan |
| `A3` | Negara (`141` grup) | `XX` `1.562` (`2.183` korban). Top 6: `US 2.992 (96)`, `IN 1.265 (7.069)`, `PH 675`, `NP 481`, `CN 426 (4.945)`, `ID 355 (1.697)` | `XX` turun `54` (`234` korban, `-1.508` oleh `R1`). `US 3.605`, `IN 1.500`, `ID 410`. Dominasi `US` dipengaruhi bias laporan berbahasa Inggris |
| `A4` | Top 10 korban | Top 3 (`4924 IN 5.000`, `6009 AF 2.100`, `2218 CN 1.765`) = `28,5%` total korban. Top 3 `ID`: `6437 (240)`, `2542 (145)`, `6503 (108)` | `4924 -> 5.001` (`R4`), `10790 -> CO 330` (`R1+R4`), `10029 -> SL 312` (`R1`). Distribusi sangat menceng |
| `A5` | Pemicu & ukuran | Hujan `8.581` (`77,8%`: `downpour 4.680`, `rain 2.592`, `continuous_rain 748`, `tropical_cyclone 561`). `medium+small` = `84,5%` | Simulasi `R5` menaikkan pemicu `unknown` `1.691 -> 2.482` (`+791`) dan ukuran `unknown` `851 -> 1.808` |
| `B1` | Keparahan & kosong | `9.648` terisi (`74,7%` nol, rata-rata `3,219`), `1.385` kosong (`12,6%`). Tertinggi (`n>=20`): `monsoon 6,482`, `tropical_cyclone 6,108`, `earthquake 5,230` | `R4` mengubah `9.710` terisi, `1.323` kosong, rata-rata `3,249`. Penyebut hanya baris terisi (kosong dipisah dari nol) |
| `B2` | Tren vs sumber | `2007`..`2017` (`10.988` kejadian) searah sumber unik: `2007` (`412`/`230`), `2010` (`1.536`/`605`), `2017` (`1.255`/`700` sumber) | Identik `v0` dan `v5`. Bukti bias cakupan pelaporan, bukan klaim kausalitas geologis |
| `B3` | Audit `v0` vs `v5` | `3.056` baris unik berubah (`27,7%`): `XX -1.508` (`R1`), `test -90` (`R2`), `exact +98` (`R3`), korban `+490` (`R4`), `unknown +791` (`R5`) | Memisahkan inferensi `R1`, normalisasi `R2`, dan simulasi `R3`..`R5` (bukan A/B testing pengguna) |
| `B4` | Akurasi lokasi | Global `exact 12,56%`, `>=25 km 20,89%`. Timpang: `US 31,58% exact` vs `IN 1,26%`, `PH 0,59%`, `NP 0,62%`, `CN 0,47%` | Global `v5`: `exact 13,45%`, `>=25 km 20,72%`. Pemetaan mikro tidak andal di negara berakurasi rendah |

![Tren Kejadian dan Sumber Pelaporan Unik 2007-2017 (B2)](../results/analitik/grafik/b2.png)

![Ringkasan Dampak Revisi v0 dibanding v5 (B3)](../results/analitik/grafik/b3.png)

---

## 6. Evaluasi Kinerja Penyimpanan (`H1`..`H5`), Ketahanan, dan Konkurensi

### 6.1 Ringkasan Skala Terbesar `S4` (`1.103.300` baris) dan Penilaian Hipotesis

| Metrik pada `S4` (`results/load.csv`, `ukuran.csv`, `ringkasan.csv`, `q5.csv`) | Delta Lake | Parquet (Snappy) | Redis (`v5`) |
|---|---:|---:|---:|
| Waktu muat median (`v0` / Redis `v5`) | `10,513 dtk` | `8,841 dtk` | `40,151 dtk` |
| Ukuran akhir (`r5`/`v5`, basis `10^6 B`) | `179,46 MB` (`105` file, `5,16x`) | `34,77 MB` (`23` file) | `719,50 MB` (`1.103.724` kunci) |
| Latensi hangat `Q1` / `Q3` p50 | `595,919` / `755,876 ms` | `296,127` / `409,691 ms` | `0,162` / `0,296 ms` |
| Latensi hangat `Q4 v5` / `Q6` p50 | `717,942` / `6.540,184 ms` | `395,172` / `4.252,377 ms` | n/a |
| Revisi `Q5` `R5` `tersebar` / `terkumpul` | `12,078 dtk` (`21` file) / `4,673 dtk` (`1` file) | `6,853 dtk` (`21` file) / `1,245 dtk` (`1` file) | n/a |

| Hipotesis (`results/hipotesis.md`) | Status | Bukti Kuantitatif dan Akar Penyebab |
|---|---|---|
| **H1** (Redis unggul di `Q1`..`Q3`, rasio naik di `S4`) | **Tidak didukung** | Syarat pertama terpenuhi: p50 hangat Redis `0,151..0,390 ms` vs Delta `354,44..755,88 ms` dan Parquet `200,41..409,69 ms` (`16/16` pasangan). Syarat kedua gagal: rasio Spark/Redis naik dari `S1` ke `S4` hanya pada `5` dari `8` pasangan dan turun pada `Q2n` Delta (`2.347x -> 2.223x`), `Q2n` Parquet (`1.327x -> 1.229x`), serta `Q3` Delta (`2.838x -> 2.554x`). Latensi Redis di bawah `0,4 ms` peka terhadap variasi kecil antarpengukuran |
| **H2** (Selisih `Q4` hangat Delta vs Parquet `< 10%`) | **Tidak didukung** | Delta lebih lambat `12,80%..81,68%` di seluruh `8` sel (`0/8` lulus). Overhead `_delta_log` dominan pada scan Snappy ~`365..621 ms` |
| **H3** (`terkumpul` Delta `<= 0,5x` file Parquet, `tersebar` `0,8..1,25`, ukuran Delta `r5` lebih besar) | **Tidak didukung** | `tersebar` (`1,000`) dan ukuran Delta `r5` (`5,16..5,25x`) terpenuhi, tetapi `terkumpul` (`tahun = 2010`) bernilai `1,000` (`1` vs `1` berkas) karena Parquet juga hanya menulis ulang satu partisi berfile tunggal |
| **H4** (Delta *time travel* `Q6` tanpa salinan, Parquet butuh salinan penuh `r2`) | **Didukung** | Delta `persiapan_byte` kosong (`52/52` baris), Parquet `persiapan_byte / byte_total(r2) = 1,000000` (`33,30 MB` di `S4`) dengan hasil audit identik (`48.288` korban, `169.516` baris berubah) |
| **H5** (Biaya muat & memori Redis `S4 v5`: `<= 600 dtk`, `< 10^9 B`) | **Didukung** | Median muat `40,151 detik` (`<= 600`) dan `used_memory = 719.499.256 byte` (`719,50 MB < 1.000 MB`) |

### 6.2 Uji Ketahanan, Pemulihan, Konkurensi, dan Sumber Daya Container

- **Gagal tulis (`results/gagal_tulis.md`, `S2` `pkill -9` mid-append):** Delta mencatat `38` berkas `part-` baru sebelum kill, dan sesudah kill jumlah berkas yatim menjadi `69` (`total_part = 90` dari `21` awal), tetapi `_delta_log` tetap atomik di `[(0, 'WRITE')]` dan membaca utuh `110.330` baris. Parquet mencatat `2` berkas `part-` baru sebelum kill. Karena `FileOutputCommitter` v1 menulis ke `_temporary/` lebih dulu, partisi aktif tetap `21` berkas (`110.330` baris utuh).
- **Pemulihan Redis (`results/pemulihan.csv`, `S1`..`S4` `v5`):** Bangun ulang dari Delta `v5` butuh `19,324`..`66,469 detik` (`S4`: `1.103.725` kunci, `718,64 MB`). Pemulihan `SIGKILL` dengan AOF `everysec` tuntas dalam `3,061`..`4,702 detik` (`S4`: `4,702 detik`) dengan `0` kunci hilang (DB `0` tidak tersentuh).
- **Konkurensi (`results/konkurensi.csv`, `S4 v5`, `60 detik`, `0` selisih):** Pada `50` klien paralel, Redis melayani **`5.649,04 QPS`** (`Q1 p50 6,728 ms`), jauh di atas Parquet `FAIR` **`6,08 QPS`** (`7.078 ms`) dan Delta `FAIR` **`2,84 QPS`** (`13.820 ms`). Pada `50` klien, setiap klien Delta hanya menyelesaikan satu putaran empat query dalam `70,5 detik`, sehingga p50 per query lebih mencerminkan antrean daripada biaya query.
- **Puncak sumber daya (`results/docker_stats/`, `40` sesi, `0` sampel dashboard):** `spark` `207,41% / 2.614,3 MiB`, `namenode` `192,11% / 1.078,3 MiB`, `redis` `179,08% / 950,7 MiB`, `datanode` `35,40% / 1.711,1 MiB` (aman dalam batas `4 GiB`).

---

## 7. Dashboard Analitik Hanya-Baca Redis

Dashboard Streamlit (`dashboard/app.py`, `dashboard/halaman/*.py`) bersifat hanya-baca Redis (diverifikasi statis tanpa impor PySpark/HDFS/CSV), menyediakan pemilih versi `v0`/`v5` dengan penjaga validitas sumber, menyatakan basis *batch* `11.033` baris asli, membedakan kosong dari nol, serta lolos `18` pengujian otomatis AppTest (termasuk uji gagal kode tidak valid). Lima halaman mencakup **Ringkasan** (`A1`/`A2`), **Negara** (`A3`/`A4` + filter `XX`), **Pola dan keterkaitan** (`A5`/`B1`), **Pelaporan** (`B2`/`B4`), dan **Versi data** (`B3` dengan pemisahan `R1`, `R2`, dan `R3`..`R5`).

![Tangkapan Layar Dashboard - Halaman Ringkasan](bukti/uas/dashboard/d1_ringkasan.png)

![Tangkapan Layar Dashboard - Halaman Versi data](bukti/uas/dashboard/d5_versi.png)

---

## 8. Peta Lifecycle Sembilan Tahap dan Skenario Pemanfaatan Aktual

| Tahap Lifecycle (`docs/lifecycle-uas.md`) | Bukti Pelaksanaan Aktual di Repositori | Status |
|---|---|---|
| 1. Evaluasi kasus bisnis | Kebutuhan, ukuran keberhasilan, kontrak `H1`..`H5`, hasil `results/hipotesis.md` | Terbukti di repo |
| 2. Identifikasi data | `docs/data.md`, sitasi Kirschbaum et al. (2010, 2015), profil data | Lengkap (cek ketentuan daring menunggu DCE) |
| 3. Akuisisi & penyaringan | Checksum raw CSV, persistensi volume HDFS, salin `S1`..`S4` + uji checksum negatif | Terbukti di repo (snapshot lokal) |
| 4. Ekstraksi | Parser multibaris `common/baca_csv.py`, muat Delta/Parquet `v0` (`exceptAll = 0/0`) | Terbukti di repo |
| 5. Validasi & pembersihan | Skema `23` kolom, generator sintetis `seed 42`, revisi `R1`..`R5` (`docs/hasil-revisi.md`) | Terbukti di repo |
| 6. Agregasi & representasi | `11` tabel `results/analitik/*.csv`, pemeriksa independen, bukti paralel Spark, muat Redis | Terbukti di repo |
| 7. Analisis | `docs/analisis-uas.md`, `ringkasan.csv`, `hipotesis.md`, uji gagal tulis/pemulihan/konkurensi | Terbukti di repo |
| 8. Visualisasi | `9` grafik PNG dan `5` halaman dashboard (`18` uji lulus + `5` tangkapan layar) | Terbukti di repo |
| 9. Pemanfaatan hasil | Tiga skenario aktual di bawah ini dengan masukan, keluaran, dan batas kesimpulan | Siap demo presentasi |

**Tiga Skenario Pemanfaatan Aktual:** (1) **Peneliti mengaudit `v0` ke `v5`** melalui halaman **Versi data**, `b3.csv`, dan `q6.csv` (`3.056` baris unik berubah, `XX` `1.562 -> 54`, `test` `90 -> 0`, korban `+490` simulasi `R4`, *time travel* `v2 -> v5` Delta tanpa salinan). (2) **Pengguna membaca tren bersama cakupan sumber berita** melalui **Ringkasan** dan **Pelaporan** (`10.988` kejadian `2007`..`2017` dibanding `230 -> 605 -> 700` sumber, mencegah klaim kausal lonjakan `2010`). (3) **Pengembang memilih arsitektur penyimpanan** berbasis `H1`..`H5` dan konkurensi: **Redis** untuk serving banyak klien (`5.649 QPS`), **Delta Lake** untuk sumber kebenaran berversi (`H4`), dan **Parquet** bila pemindaian statis berbiaya ruang rendah diprioritaskan (`H2`, `H3`).

---

## 9. Tata Kelola, Risiko, Kesimpulan, dan Sumber

**Provenance dan Batas Keamanan:** Jejak data utuh dari `Raw CSV (SHA-256)` -> `S1..S4` -> `R1..R5` -> `Delta v0..v5 & Parquet` -> `results/analitik/*.csv` -> `Redis DB 3` -> `Dashboard`. Keterbatasan: klaster berjalan pada satu host dengan `1` DataNode dan replikasi `1` (bukan bukti toleransi kegagalan klaster produksi), sedangkan nomor DB Redis (`DB 0` vs `DB 3`) hanya memisahkan *keyspace* dan **bukan kontrol akses atau otorisasi pengguna** (audit binding jaringan, ACL, dan firewall wajib dilakukan sebelum dibuka ke jaringan luar). Pekerjaan penutupan yang menunggu manusia meliputi verifikasi ketentuan daring NASA GLC oleh DCE, tinjauan manusia, render PDF dan verifikasi `<= 10` halaman, serta latihan presentasi `10` menit.

**Kesimpulan dan Rekomendasi:** (1) Alur *batch* Big Data NASA GLC terbukti konsisten penuh lintas `11.033` hingga `1.103.300` baris dan versi `v0`..`v5` dengan bukti paralel Spark nyata. (2) Pemicu hujan mendominasi (`77,8%`), namun pembacaan tren dan risiko wilayah wajib menyertakan bias sumber berita (`B2`) dan ketimpangan akurasi lokasi (`B4`). (3) **Arsitektur hibrida Delta Lake + Redis** direkomendasikan untuk katalog publik berversi yang melayani banyak pengguna, dilengkapi `VACUUM` berkala pada Delta untuk menahan amplifikasi ruang `> 5x`, sementara Parquet tetap lebih efisien bila riwayat versi tidak dibutuhkan.

**Pustaka dan Bukti Utama:** Kirschbaum et al. (2010), *Natural Hazards* 52(3), 561–575. Kirschbaum et al. (2015), *Geomorphology* 249, 4–15. NASA Goddard Space Flight Center, *Global Landslide Catalog Export* (`https://data.nasa.gov/dataset/global-landslide-catalog-export`, diunduh 28 Okt 2026). Arsip lengkap tersedia pada `docs/laporan-uas-lengkap.md`, `docs/{data,mesin,versi,hasil-revisi,analisis-uas,lifecycle-uas}.md`, `docs/bukti/uas/pemrosesan_spark.log`, serta `results/`.
