# Hari 1. Lingkungan, profil data, dan aturan baca CSV

Tanggal: [isi tanggal]

Centang tugas setelah pull request digabung dan bukti ada. Pemilik tugas yang mencentang.

## Tugas

- [ ] **Project Lead dan QA**: Buat repositori dan struktur folder. Kunci versi image Docker, Spark, dan delta-spark yang saling cocok. Catat aturan "tanpa cleaning" dari bagian A di keputusan.md.
  - Keluaran dan bukti: Repositori GitHub, docs/keputusan.md
- [ ] **Data Collection Engineer**: Jalankan profil CSV dan cocokkan dengan Tabel 3 dan 4 di Rancangan. Verifikasi 11.060 baris fisik, 11.033 record, dan daftar event_id dari 7 record multiline.
  - Keluaran dan bukti: docs/profil-data.md, daftar 7 event_id multiline
- [ ] **Storage Engineer A**: Jalankan Redis dengan AOF everysec di Docker Compose. Uji tulis dan baca satu HASH dan satu sorted set lewat redis-py.
  - Keluaran dan bukti: Redis hidup, redis/smoke_test.py lolos
- [ ] **Storage Engineer B**: Jalankan NameNode, DataNode, dan Spark di Docker Compose. Uji tulis dan baca satu tabel Delta kecil di HDFS.
  - Keluaran dan bukti: docker compose up menyalakan HDFS dan Spark, tabel Delta uji terbaca
- [ ] **Performance Analyst**: Buat kerangka cek_roundtrip.py: hitung baris, kumpulan event_id, dan hash per baris dari 31 kolom asli, lalu bandingkan dengan CSV sumber.
  - Keluaran dan bukti: benchmark/cek_roundtrip.py (versi awal)

**Selesai kalau: seluruh layanan menyala dengan satu perintah, profil data tercatat, dan aturan membaca CSV (multiLine, quote, escape, UTF-8, semua kolom teks) disepakati.**

## Laporan akhir hari (diisi Project Lead)

| Bagian | Isi |
|---|---|
| Yang selesai | |
| Yang belum selesai | |
| Kendala | |
| Keputusan baru | |
| Rencana hari berikutnya | |
| Status keseluruhan | Sesuai jadwal / terlambat / perlu bantuan |
