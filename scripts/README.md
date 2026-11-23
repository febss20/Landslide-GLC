# scripts/ (Data Collection Engineer)

Penjaga data masukan: profil, checksum, hash acuan, dan penyalinan ke HDFS.

## Yang harus kamu tulis

| Hari | Berkas | Kontrak |
|---|---|---|
| 1 | `scripts/profil_csv.py` | Hitung profil CSV dan tulis `docs/profil-data.md`. Semua angka di `docs/angka-acuan.md` harus terbukti. Kalau ada yang berbeda, lapor ke Project Lead sebelum lanjut |
| 1 | Daftar `event_id` dari 7 record multiline | Masuk ke `docs/profil-data.md` |
| 2 | Salin CSV ke `/glc/raw/` di HDFS dan catat SHA-256 | Salinan harus sama dengan checksum di `docs/keputusan.md`. Catat di `docs/data.md` |
| 2 | `common/baca_csv.py` | Memenuhi `docs/kontrak-teknis.md` bagian 3. Dipakai Storage Engineer B dan Performance Analyst |
| 3 | Hash per baris dari CSV sumber | Sebagai acuan perbandingan. Periksa juga 7 record multiline pada hasil ekspor |
| 4 | `scripts/telusur_ekspor.py`, `docs/data.md` | Jelaskan mengapa SHA-256 berkas ekspor berbeda dari CSV sumber (hanya urutan record, bukan isi), dan lengkapi `docs/data.md`. Catatan penelusuran ada di `docs/keputusan.md`, bukti `docs/bukti/telusur_ekspor.log`. Dikerjakan Project Lead karena Data Collection Engineer belum melapor (D20) |
| 5 | `docs/data.md` final | Sumber, tanggal unduh, dan checksum (termasuk salinan di HDFS) |

## Catatan untuk UAS: S2 ditunda (keputusan D16)

Tidak ada generator S2 di UTS. Yang perlu diketahui saat nanti dikerjakan:

- Rumus `event_id asli x 1.000 + k` dari Rancangan menghasilkan `event_id` ganda dengan baris asli (97 di S2, 1.081 di S4).
- Rumus pengganti yang sudah dipakai di Rancangan: `event_id asli + k x 1.000.000` dengan k = 0 untuk baris asli. Asal baris = `event_id % 1.000.000`, nomor salinan = `event_id // 1.000.000`.
- `is_synthetic` dan `source_event_id` ditambahkan di UAS. D30 menetapkan skema bersih 23 kolom, menggantikan rencana lama 33 kolom.

## Hal yang perlu diperhatikan

- Jangan mengedit `data/raw/Global_Landslide_Catalog_Export_rows.csv`. Perubahan satu byte berarti checksum dan seluruh bukti harus diulang.
- `docs/data.md` harus memuat tautan sumber dataset dan tanggal unduh. Data masukan dari lead belum menyebut keduanya.

## Generator UAS, kartu T2

Masukan adalah `data/generated/s1.csv` dari T1. Faktor diambil dari `FAKTOR_SKENARIO`, yaitu S2 10 kali, S3 50 kali, dan S4 100 kali. Generator menyalin seluruh byte S1 terlebih dahulu, lalu menambahkan salinan. Satu urutan acak seed 42 digunakan untuk latitude, longitude, bulan, dan hari. D32 menjaga hasil pembulatan lima desimal tetap di dalam batas 0,5 derajat.

```
docker compose exec -T spark python scripts/data/generate.py --skenario s2
docker compose exec -T spark python scripts/data/generate.py --skenario s3
docker compose exec -T spark python scripts/data/generate.py --skenario s4
docker compose exec -T spark python scripts/data/periksa_skenario.py --skenario s4 --log docs/bukti/uas/T2_s4.log
docker compose exec -T spark python -m unittest tests.test_generate tests.test_hash_acuan
```

Keluaran lama ditolak dengan kode 2 tanpa `--muat-ulang`. Dengan opsi itu, keluaran lama baru diganti setelah berkas sementara lulus pemeriksaan. `--seed`, `--sumber`, `--output`, dan `--log` dapat diberikan. Pemeriksa hanya membaca CSV, tidak memakai Spark atau HDFS. CSV skenario tidak di-commit dan kartu ini tidak menulis results. Penyalinan ke HDFS dilakukan pada T3a.

## Salin skenario UAS ke HDFS, kartu T3a

Jalankan dari komputer setelah T1 dan T2 selesai. Skrip memakai Docker Compose untuk mengakses NameNode, bukan menjalankan Docker dari container Spark.

```
python scripts/salin_skenario_ke_hdfs.py --skenario semua --log docs/bukti/uas/T3a_semua.log
python -B -m unittest tests.test_salin_skenario_ke_hdfs
```

Pilihan skenario adalah s1, s2, s3, s4, atau semua. Sumber host ada di `data/generated/s{n}.csv`, sumber NameNode di `/input/generated/s{n}.csv`. Tujuan mengikuti `UAS_ROOT` melalui `common.config.jalur_skenario`, dengan bawaan `/glc/uas/s{n}/csv/data.csv`. Tetapkan variabel lingkungan host sebelum menjalankan bila memakai lingkungan terpisah. Skrip meneruskan UAS_ROOT, AGREGAT_ROOT, dan REDIS_DB_UAS ke perintah Docker.

Seluruh sumber diperiksa sebelum penyalinan dimulai. Checksum mount NameNode harus sama dengan sumber host. Penyalinan memakai `hdfs dfs -put -f`, sehingga aman dijalankan ulang untuk mengganti salinan CSV. Setelah tulis, K1 memeriksa berkas, K2 membandingkan SHA-256, dan K3 membandingkan ukuran byte. Kode keluar 1 berarti gagal dan salinan tersebut belum boleh dipakai kartu berikutnya. Tidak ada penulisan results atau perubahan CSV lokal.

Fungsi `periksa(skenario, lokal, tujuan, cetak)` dapat digunakan tanpa menyalin ulang untuk pemeriksaan C13. Uji integrasi negatif T3a merusak satu byte di salinan HDFS setelah penulisan dan sebelum pemeriksaan, lalu memastikan jalur CLI mengembalikan kode 1. Salinan dipulihkan melalui penyalinan normal dan diperiksa lagi.
