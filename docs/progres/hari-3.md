# Hari 3. Data masuk ke Redis dan data keluar dari semua storage

Tanggal: [isi tanggal]

Centang tugas setelah pull request digabung dan bukti ada. Pemilik tugas yang mencentang.

## Tugas

- [ ] **Project Lead dan QA**: Pantau jadwal dan catat selisih yang ditemukan pada uji baca balik.
  - Keluaran dan bukti: Daftar selisih di docs/keputusan.md
- [ ] **Data Collection Engineer**: Siapkan hash per baris dari CSV sumber sebagai acuan perbandingan, dan periksa 7 record multiline pada hasil ekspor.
  - Keluaran dan bukti: Berkas hash acuan, hasil pemeriksaan 7 record
- [ ] **Storage Engineer A**: Selesaikan loader dari Delta v0: tulis HASH per kejadian dan sorted set, lalu SET glc:current 0. Tulis redis/ekspor.py yang membaca semua HASH dan menulis CSV.
  - Keluaran dan bukti: 11.033 HASH, sorted set 9.648 anggota, ekspor CSV Redis
- [ ] **Storage Engineer B**: Tulis delta/baca_keluar.py: baca versionAsOf 0, ekspor 31 kolom asli ke CSV, lalu jalankan DESCRIBE HISTORY.
  - Keluaran dan bukti: Ekspor CSV Delta, riwayat satu commit
- [ ] **Performance Analyst**: Tulis parquet/baca_keluar.py dan jalankan cek_roundtrip.py pada ketiga hasil ekspor.
  - Keluaran dan bukti: Laporan cek_roundtrip untuk Delta, Parquet, dan Redis

**Selesai kalau: ketiga storage menghasilkan ekspor CSV dan setiap ekspor lulus cek_roundtrip, atau selisihnya sudah dicatat beserta penyebabnya.**

## Laporan akhir hari (diisi Project Lead)

| Bagian | Isi |
|---|---|
| Yang selesai | |
| Yang belum selesai | |
| Kendala | |
| Keputusan baru | |
| Rencana hari berikutnya | |
| Status keseluruhan | Sesuai jadwal / terlambat / perlu bantuan |
