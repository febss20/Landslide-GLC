# Lampiran Penelusuran Angka Laporan dan Slide UAS

Daftar penutupan UAS syarat nomor 6 (`docs/rencana-implementasi-uas.md` bagian 11): setiap angka yang dikutip pada laporan utama dan slide dapat ditelusuri satu baris per angka ke berkas hasil di `results/` atau log bukti di `docs/bukti/uas/`. Tidak ada angka perkiraan yang ditulis sebagai hasil pengujian.

## 1. Data, cleaning, generator, dan revisi (T1 sampai T4c)

| Pokok | Angka | Berkas sumber | Kunci / baris rujukan |
|---|---|---|---|
| Jumlah record asli S1 | `11.033` baris, `23` kolom bersih | `docs/bukti/uas/T1_s1.log` | Baris `K1`, `K2` |
| Record multiline utuh | `7` dari `7` | `docs/bukti/uas/T1_s1.log` | Baris `K9` |
| Total korban v0 (asli S1) | `31.061` (`9.648` terisi, `1.385` kosong) | `results/analitik/a1.csv`, `results/analitik/b1.csv` | Penjumlahan `versi=v0` |
| Negara kosong v0 (`XX`) | `1.562` baris | `results/analitik/b3.csv` | Baris `negara_kosong` (`nilai_v0`) |
| Jumlah record S2, S3, S4 | `110.330`, `551.650`, `1.103.300` | `results/load.csv` | Kolom `baris` (`s2`, `s3`, `s4`) |
| Baris koreksi S1 R1 sampai R5 | `1.508`, `90`, `110`, `552`, `1.103` | `docs/hasil-revisi.md`, `results/q5.csv` | Baris `s1`, `tersebar`, `r1..r5` |
| Baris koreksi S4 R1 sampai R5 | `150.800`, `9.000`, `11.033`, `55.165`, `110.330` | `docs/hasil-revisi.md`, `results/q5.csv` | Baris `s4`, `tersebar`, `r1..r5` |
| Baris unik berubah S1 (R1 sampai R5) | `3.056` baris | `results/analitik/b3.csv` | Baris `baris_berubah` |

## 2. Hasil analitik A1 sampai B4 (T5, P03)

| Kode | Ukuran | Angka v0 | Angka v5 | Berkas sumber |
|---|---|---:|---:|---|
| A1 | Total kejadian dan korban | `11.033` / `31.061` | `11.033` / `31.551` | `results/analitik/a1.csv` |
| A1 | Kejadian tahun puncak 2010 | `1.536` | `1.536` | `results/analitik/a1.csv` |
| A2 | Bulan terbanyak (Juli) | `1.294` | `1.294` | `results/analitik/a2.csv` |
| A3 | Lima negara teratas (tanpa `XX`) | US `2.992`, IN `1.265`, PH `675`, NP `481`, CN `426` | US `3.605`, IN `1.500`, PH `728`, NP `548`, CN `458` | `results/analitik/a3.csv` |
| A3 | Indonesia (`ID`) jumlah / korban | `355` / `1.697` | `410` / `1.815` | `results/analitik/a3.csv` |
| A4 | Kejadian paling mematikan (`event_id 4924`) | `5.000` korban (`IN`) | `5.001` korban (`IN`, +1 oleh R4 S1) | `results/analitik/a4.csv` |
| A5 | Pemicu `downpour`, `rain`, `unknown`, `kosong` | `4.680`, `2.592`, `1.691`, `23` | `unknown` naik ke `2.482` | `results/analitik/a5.csv` |
| B1 | Penyebut korban terisi / > 0 / = 0 / kosong | `9.648` / `2.442` / `7.206` / `1.385` | `9.710` / `2.816` / `6.894` / `1.323` | `results/analitik/b1.csv`, `results/analitik/kubus.csv` |
| B2 | Kejadian 2007 sampai 2017 | `10.988` | `10.988` | `results/analitik/b2.csv` |
| B2 | Jumlah sumber berbeda 2007 / 2010 / 2017 | `230` / `605` / `700` | `230` / `605` / `700` | `results/analitik/b2.csv` |
| B3 | Negara kosong, `test`, `exact`, korban, `unknown` | `1.562`, `90`, `1.386`, `31.061`, `1.691` | `54`, `0`, `1.484`, `31.551`, `2.482` | `results/analitik/b3.csv` |
| B4 | Kombinasi `(kode, akurasi)` | `569` | `601` | `results/analitik/akurasi.csv`, `results/analitik/b4.csv` |

## 3. Pemrosesan paralel Spark (P02)

| Ukuran | Angka | Berkas sumber |
|---|---|---|
| Konfigurasi efektif P02 (Q4 S4 Delta v0) | `master=local[*]`, `defaultParallelism=2`, `shuffle_partitions=8`, `adaptive=true` | `docs/bukti/uas/pemrosesan_spark.log` |
| Eksekusi paralel nyata | `2` task berjalan bersamaan pada stage scan/agregasi, `112` kelompok, `1.103.300` baris | `docs/bukti/uas/pemrosesan/q4_s4_delta_v0_stages.json`, `pemrosesan_spark.log` |

## 4. Benchmark inti dan hipotesis H1 sampai H5 (L1, U1, Q1 sampai Q6, H)

| Hipotesis / Uji | Ukuran | Angka aktual | Status | Berkas sumber |
|---|---|---|---|---|
| H1 (Q1 sampai Q3 hangat, v5) | p50 Redis (S1 sampai S4) | `0,151` sampai `0,390` ms | **Tidak didukung** | `results/ringkasan.csv`, `results/hipotesis.md` |
| H1 (Q1 sampai Q3 hangat, v5) | p50 Delta / Parquet (S1 sampai S4) | `354,44` sampai `755,88` ms / `200,41` sampai `409,69` ms | **Tidak didukung** (Redis tercepat pada 16 dari 16 pasangan, rasio S4 > S1 hanya pada 5 dari 8 pasangan) | `results/ringkasan.csv`, `results/hipotesis.md` |
| H2 (Q4 hangat, v0 dan v5) | Selisih relatif Delta dibanding Parquet | `12,80%` sampai `81,68%` (0 dari 8 di bawah `10%`) | **Tidak didukung** | `results/ringkasan.csv`, `results/hipotesis.md` |
| H3 (Q5 R3 sampai R5, S2 sampai S4) | Rasio `file_ditambah` tersebar / terkumpul | `1,000` (dalam `[0,8; 1,25]`) / `1,000` (> `0,5`) | **Tidak didukung** | `results/q5.csv`, `results/hipotesis.md` |
| H3 / U1 (tahap r5, S4) | `byte_total` Delta dibanding Parquet | `179.460.398` vs `34.769.171` byte (`5,16x`) | Delta > Parquet terpenuhi | `results/ukuran.csv`, `results/hipotesis.md` |
| H4 (Q6 time travel v2 ke v5) | Persiapan Delta / rasio `persiapan_byte` Parquet thd r2 | Kosong (`52/52` baris) / `1,000000` (S1 sampai S4) | **Didukung** | `results/q6.csv`, `results/ukuran.csv`, `results/hipotesis.md` |
| H4 (Q6 S1 sampai S4) | `(selisih_korban, baris_berubah)` | S1 `(490, 1.697)`, S2 `(4.802, 16.970)`, S3 `(24.144, 84.709)`, S4 `(48.288, 169.516)` | Identik Delta dan Parquet | `results/q6.csv` |
| H5 (L1 + U1 Redis S4 v5) | Median muat / `used_memory` | `40,151` detik (`<= 600` detik) / `719.499.256` byte (`< 10^9` byte) | **Didukung** | `results/load.csv`, `results/ukuran.csv`, `results/hipotesis.md` |

## 5. Kartu cadangan (G1, P1, K1)

| Kartu | Ukuran | Angka aktual | Berkas sumber |
|---|---|---|---|
| G1 | Baris sebelum / sesudah `pkill -9` (S2 `g1`) | Delta `110.330 -> 110.330` (versi `[(0, 'WRITE')]`, 38 part baru sebelum kill, `total_part=90` dari 21 awal sesudah kill), Parquet `110.330 -> 110.330` (2 part baru sebelum kill, partisi aktif tetap 21 berkas) | `results/gagal_tulis.md`, `docs/bukti/uas/G1_gagal_tulis.log` |
| P1 | Waktu `bangun-ulang` S1 sampai S4 | `19,324`, `23,260`, `42,202`, `66,469` detik | `results/pemulihan.csv` |
| P1 | Pemulihan `SIGKILL` S1 sampai S4 dan kunci hilang | `3,221`, `4,193`, `3,061`, `4,702` detik. `0` kunci hilang pada seluruh skenario (AOF aktif). DB 0 tetap `0` | `results/pemulihan.csv`, `docs/bukti/uas/P1_pemulihan.log` |
| K1 | Total QPS gabungan 4 query pada 50 klien (S4 v5) | Redis `~5.649` QPS (`p50 6,70..13,59` ms), Parquet `~6,08` QPS (`p50 6,24..12,36` detik), Delta `~2,84` QPS (`p50 13,82..26,78` detik), `0` salah jawaban | `results/konkurensi.csv`, `docs/bukti/uas/K1_*.log` |
