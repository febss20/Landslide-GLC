# Penilaian Hipotesis H1 sampai H5

Dihasilkan otomatis oleh `benchmark/nilai_hipotesis.py` mengikuti ambang bagian 5 `docs/rencana-implementasi-uas.md` tanpa penyesuaian ambang pascahasil. Seluruh angka dapat ditelusuri ke berkas mentah di `results/`. Persentil memakai metode peringkat terdekat (`ceil(p/100 x n)`), sehingga dengan 10 ulangan p50 adalah nilai ke-5 dan p95 adalah nilai ke-10 (nilai terbesar).

## Ringkasan status

| Kode | Sumber berkas | Status | Ringkasan bukti |
|---|---|---|---|
| H1 | `results/ringkasan.csv` (Q1 sampai Q3, v5, hangat) | **Tidak didukung** | Seluruh 16 pasangan (skenario, query) memiliki p50 Redis lebih rendah dari Delta dan Parquet (True), dan seluruh 8 rasio p50 Spark/Redis di S4 lebih besar dari S1 (False). Hasil banyak klien (K1, 1 sampai 50 klien pada S4 v5) ikut tercatat pada bagian H1. |
| H2 | `results/ringkasan.csv` (Q4, v0 dan v5, hangat) | **Tidak didukung** | Selisih relatif abs(p50 Delta - p50 Parquet) / p50 Parquet berkisar 12.80% sampai 81.68% (ambang < 10,00% pada setiap skenario dan versi). Jumlah pasangan lulus ambang: 0 dari 8. |
| H3 | `results/q5.csv` (R3 sampai R5), `results/ukuran.csv` (r5) | **Tidak didukung** | Pada S2 sampai S4 (R3 sampai R5): rasio tersebar dalam [0,8; 1,25] = True, rasio terkumpul <= 0,5 = False, dan byte_total Delta > Parquet pada r5 = True. Pada varian terkumpul (partisi tunggal tahun=2010), Parquet juga hanya menulis ulang satu partisi terdampak yang berisi satu berkas data sehingga rasio file_ditambah Delta terhadap Parquet bernilai 1,000 (> 0,5). |
| H4 | `results/q6.csv`, `results/ukuran.csv` (Parquet r2) | **Didukung** | Seluruh 52 baris Delta di results/q6.csv memiliki persiapan_byte kosong (True), dan rasio persiapan_byte Parquet terhadap byte_total Parquet tahap r2 berada di [0,8; 1,2] pada S1 sampai S4 (True). |
| H5 | `results/load.csv` (Redis S4 v5), `results/ukuran.csv` (Redis S4 v5) | **Didukung** | Median waktu muat Redis S4 v5 dari database kosong = 40.151 detik (ambang <= 600,000 detik, lulus=True), dan used_memory = 719499256 byte (719.50 MB desimal, ambang < 1.000.000.000 byte, lulus=True). Pada uji SIGKILL P1 S4, kunci bertahan 1103725/1103725 (hilang 0 kunci, pulih dalam 4.702 detik). |

## H1. Latensi Q1 sampai Q3 hangat (Redis dibanding Delta dan Parquet)

Status: **Tidak didukung**

| Skenario | Query | p50 Redis (ms) | p50 Delta (ms) | p50 Parquet (ms) | Rasio Delta/Redis | Rasio Parquet/Redis | Redis tercepat |
|---|---|---:|---:|---:|---:|---:|---|
| s1 | Q1 | 0.165 | 493.954 | 239.423 | 2993.66x | 1451.05x | Ya |
| s1 | Q2g | 0.182 | 469.822 | 217.692 | 2581.44x | 1196.11x | Ya |
| s1 | Q2n | 0.151 | 354.435 | 200.409 | 2347.25x | 1327.21x | Ya |
| s1 | Q3 | 0.259 | 735.047 | 329.530 | 2838.02x | 1272.32x | Ya |
| s2 | Q1 | 0.274 | 582.240 | 304.724 | 2124.96x | 1112.13x | Ya |
| s2 | Q2g | 0.306 | 458.299 | 209.810 | 1497.71x | 685.65x | Ya |
| s2 | Q2n | 0.213 | 383.595 | 207.144 | 1800.92x | 972.51x | Ya |
| s2 | Q3 | 0.318 | 703.088 | 340.016 | 2210.97x | 1069.23x | Ya |
| s3 | Q1 | 0.240 | 611.530 | 292.282 | 2548.04x | 1217.84x | Ya |
| s3 | Q2g | 0.214 | 440.322 | 255.492 | 2057.58x | 1193.89x | Ya |
| s3 | Q2n | 0.222 | 364.409 | 219.022 | 1641.48x | 986.59x | Ya |
| s3 | Q3 | 0.390 | 749.613 | 393.432 | 1922.08x | 1008.80x | Ya |
| s4 | Q1 | 0.162 | 595.919 | 296.127 | 3678.51x | 1827.94x | Ya |
| s4 | Q2g | 0.161 | 475.768 | 264.495 | 2955.08x | 1642.83x | Ya |
| s4 | Q2n | 0.186 | 413.498 | 228.620 | 2223.11x | 1229.14x | Ya |
| s4 | Q3 | 0.296 | 755.876 | 409.691 | 2553.64x | 1384.09x | Ya |

| Query | Storage Spark | Rasio S1 (Spark/Redis) | Rasio S4 (Spark/Redis) | Rasio S4 > S1 |
|---|---|---:|---:|---|
| Q1 | delta | 2993.66x | 3678.51x | Ya |
| Q1 | parquet | 1451.05x | 1827.94x | Ya |
| Q2g | delta | 2581.44x | 2955.08x | Ya |
| Q2g | parquet | 1196.11x | 1642.83x | Ya |
| Q2n | delta | 2347.25x | 2223.11x | Tidak |
| Q2n | parquet | 1327.21x | 1229.14x | Tidak |
| Q3 | delta | 2838.02x | 2553.64x | Tidak |
| Q3 | parquet | 1272.32x | 1384.09x | Ya |

### Bukti tambahan banyak klien (K1, `results/konkurensi.csv`, S4 v5)

| Storage | Klien | Total QPS (4 query) | p50 Q1 (ms) | p95 Q1 (ms) | p50 Q3 (ms) | p95 Q3 (ms) |
|---|---:|---:|---:|---:|---:|---:|
| redis | 1 | 8771.163 | 0.077 | 0.137 | 0.153 | 0.267 |
| redis | 10 | 5717.123 | 1.324 | 2.344 | 2.693 | 4.116 |
| redis | 50 | 5649.036 | 6.728 | 12.886 | 13.590 | 22.303 |
| delta | 1 | 2.154 | 335.863 | 672.814 | 675.019 | 1144.662 |
| delta | 10 | 2.840 | 2923.153 | 3339.709 | 5607.501 | 6211.166 |
| delta | 50 | 2.836 | 13819.734 | 16180.187 | 26782.077 | 28266.747 |
| parquet | 1 | 3.847 | 176.309 | 353.355 | 356.964 | 648.313 |
| parquet | 10 | 5.726 | 1088.555 | 2145.893 | 2023.490 | 3209.145 |
| parquet | 50 | 6.076 | 7077.749 | 7702.007 | 12361.108 | 13473.905 |

## H2. Kesetaraan agregasi Q4 hangat (Delta dibanding Parquet)

Status: **Tidak didukung**

| Versi | Skenario | p50 Delta (ms) | p50 Parquet (ms) | Selisih relatif | Ambang < 10% |
|---|---|---:|---:|---:|---|
| v0 | s1 | 740.164 | 440.272 | 68.12% | Tidak |
| v0 | s2 | 667.476 | 380.768 | 75.30% | Tidak |
| v0 | s3 | 678.603 | 455.688 | 48.92% | Tidak |
| v0 | s4 | 700.016 | 620.582 | 12.80% | Tidak |
| v5 | s1 | 644.784 | 364.829 | 76.74% | Tidak |
| v5 | s2 | 630.665 | 375.434 | 67.98% | Tidak |
| v5 | s3 | 648.695 | 419.149 | 54.76% | Tidak |
| v5 | s4 | 717.942 | 395.172 | 81.68% | Tidak |

## H3. Penulisan revisi Q5 (R3 sampai R5) dan ukuran tahap r5

Status: **Tidak didukung**

| Skenario | Putaran | Varian | file_ditambah Delta | file_ditambah Parquet | Rasio Delta/Parquet | Lulus ambang |
|---|---|---|---:|---:|---:|---|
| s2 | r3 | tersebar | 15 | 15 | 1.000 | Ya |
| s2 | r3 | terkumpul | 1 | 1 | 1.000 | Tidak |
| s2 | r4 | tersebar | 16 | 16 | 1.000 | Ya |
| s2 | r4 | terkumpul | 1 | 1 | 1.000 | Tidak |
| s2 | r5 | tersebar | 19 | 19 | 1.000 | Ya |
| s2 | r5 | terkumpul | 1 | 1 | 1.000 | Tidak |
| s3 | r3 | tersebar | 18 | 18 | 1.000 | Ya |
| s3 | r3 | terkumpul | 1 | 1 | 1.000 | Tidak |
| s3 | r4 | tersebar | 21 | 21 | 1.000 | Ya |
| s3 | r4 | terkumpul | 1 | 1 | 1.000 | Tidak |
| s3 | r5 | tersebar | 21 | 21 | 1.000 | Ya |
| s3 | r5 | terkumpul | 1 | 1 | 1.000 | Tidak |
| s4 | r3 | tersebar | 21 | 21 | 1.000 | Ya |
| s4 | r3 | terkumpul | 1 | 1 | 1.000 | Tidak |
| s4 | r4 | tersebar | 21 | 21 | 1.000 | Ya |
| s4 | r4 | terkumpul | 1 | 1 | 1.000 | Tidak |
| s4 | r5 | tersebar | 21 | 21 | 1.000 | Ya |
| s4 | r5 | terkumpul | 1 | 1 | 1.000 | Tidak |

| Skenario | byte_total Delta r5 | byte_total Parquet r5 | Rasio ukuran Delta/Parquet | Delta > Parquet |
|---|---:|---:|---:|---|
| s2 | 32004250 | 6094602 | 5.251x | Ya |
| s3 | 97883223 | 18807997 | 5.204x | Ya |
| s4 | 179460398 | 34769171 | 5.161x | Ya |

## H4. Biaya persiapan time travel Q6 (v2 dibanding v5)

Status: **Didukung**

Delta `persiapan_byte` kosong pada semua baris: Ya.

| Skenario | persiapan_byte Parquet | byte_total Parquet r2 | Rasio | Dalam [0,8; 1,2] |
|---|---:|---:|---:|---|
| s1 | 3156235 | 3156235 | 1.000000 | Ya |
| s2 | 5972272 | 5972272 | 1.000000 | Ya |
| s3 | 18178864 | 18178864 | 1.000000 | Ya |
| s4 | 33300011 | 33300011 | 1.000000 | Ya |

## H5. Kelayakan muat dan memori Redis S4 v5

Status: **Didukung**

| Ukuran | Nilai aktual | Ambang | Lulus |
|---|---|---|---|
| Tiga ulangan detik (`results/load.csv`) | 47.291, 40.151, 39.636 detik | 3 ulangan dari DB kosong | Ya |
| Median waktu muat | 40.151 detik | <= 600,000 detik | Ya |
| `used_memory` (`results/ukuran.csv`) | 719499256 byte | < 1.000.000.000 byte | Ya |

### Bukti tambahan pemulihan container mati dan bangun-ulang (P1, `results/pemulihan.csv`)

| Skenario | Jenis | Kunci sebelum | Kunci sesudah | Detik | used_memory (byte) |
|---|---|---:|---:|---:|---:|
| s1 | bangun-ulang | 22909 | 11452 | 19.324 | 7894976 |
| s1 | kill | 11452 | 11452 | 3.221 | 7554136 |
| s2 | bangun-ulang | 11452 | 110753 | 23.260 | 71515992 |
| s2 | kill | 110753 | 110753 | 4.193 | 71252688 |
| s3 | bangun-ulang | 110753 | 552075 | 42.202 | 360679896 |
| s3 | kill | 552075 | 552075 | 3.061 | 358491080 |
| s4 | bangun-ulang | 552075 | 1103725 | 66.469 | 718644152 |
| s4 | kill | 1103725 | 1103725 | 4.702 | 710902624 |

## Keterbatasan pengukuran dan cadangan

- Pengukuran menggunakan satu host Docker dengan Spark lokal (`local[*]`) dan batas seragam 4 GB RAM serta 2 CPU per layanan (D24).
- Pada cache dingin Spark, container `spark` dimulai ulang sebelum eksekusi, tetapi cache halaman sistem operasi VM Docker tidak dikosongkan.
- Uji cadangan G1 (`results/gagal_tulis.md`), P1 (`results/pemulihan.csv`), dan K1 (`results/konkurensi.csv`) telah dijalankan dan hasilnya dicatat terpisah dari ambang inti.
