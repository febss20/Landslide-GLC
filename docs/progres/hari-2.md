# Hari 2. Data masuk ke Delta Lake dan Parquet

Tanggal: [isi tanggal]

Centang tugas setelah pull request digabung dan bukti ada. Pemilik tugas yang mencentang.

## Tugas

- [ ] **Project Lead dan QA**: Tinjau pull request dan periksa jumlah baris di Delta dan Parquet sama dengan 11.033.
  - Keluaran dan bukti: Pull request ditinjau
- [ ] **Data Collection Engineer**: Salin CSV mentah ke zona raw di HDFS dan catat checksum SHA-256. Tulis modul baca CSV bersama (common/baca_csv.py) yang dipakai semua skrip muat.
  - Keluaran dan bukti: Checksum di docs/data.md, common/baca_csv.py
- [ ] **Storage Engineer A**: Rancang pemetaan Redis: bentuk kunci glc:v0:event:{event_id}, sorted set glc:v0:z:fatality, dan aturan field kosong. Tulis loader awal dengan sumber sementara Parquet.
  - Keluaran dan bukti: redis/kunci.md, prototipe redis/loader.py
- [ ] **Storage Engineer B**: Tulis delta/muat_raw.py: baca CSV lewat modul bersama, tambah kolom tahun, tulis tabel Delta dengan partisi tahun dalam satu commit.
  - Keluaran dan bukti: Tabel Delta v0 di HDFS, 11.033 baris
- [ ] **Performance Analyst**: Tulis parquet/muat_raw.py dengan opsi baca identik, lalu tulis Parquet Snappy dengan partisi tahun.
  - Keluaran dan bukti: Parquet baseline di HDFS, 11.033 baris

**Selesai kalau: Delta v0 dan Parquet masing-masing berisi 11.033 baris dan 31 kolom asli, dan ketujuh record multiline terbaca utuh.**

## Laporan akhir hari (diisi Project Lead)

| Bagian | Isi |
|---|---|
| Yang selesai | |
| Yang belum selesai | |
| Kendala | |
| Keputusan baru | |
| Rencana hari berikutnya | |
| Status keseluruhan | Sesuai jadwal / terlambat / perlu bantuan |
