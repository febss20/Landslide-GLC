# Hari 1. Lingkungan, profil data, dan aturan baca CSV

Tanggal: 28 Oktober 2026 (dimulai). Diselesaikan dan ditinjau sampai 30 Oktober 2026.

Centang tugas setelah pull request digabung dan bukti ada. Pemilik tugas yang mencentang.

## Tugas

- [x] **Project Lead dan QA**: Buat repositori dan struktur folder. Kunci versi image Docker, Spark, dan delta-spark yang saling cocok. Catat aturan "tanpa cleaning" dari bagian A di keputusan.md.
  - Keluaran dan bukti: Repositori GitHub, docs/keputusan.md (D1, D2, D17), docs/versi.md (7 komponen berstatus Ya)
- [x] **Data Collection Engineer**: Jalankan profil CSV dan cocokkan dengan Tabel 3 dan 4 di Rancangan. Verifikasi 11.060 baris fisik, 11.033 record, dan daftar event_id dari 7 record multiline.
  - Keluaran dan bukti: docs/profil-data.md, daftar 7 event_id multiline (955, 4713, 7148, 10276, 10799, 10568, 10979)
- [x] **Storage Engineer A**: Jalankan Redis dengan AOF everysec di Docker Compose. Uji tulis dan baca satu HASH dan satu sorted set lewat redis-py.
  - Keluaran dan bukti: Redis hidup, redis/smoke_test.py lolos (docs/bukti/smoke_redis.log, commit 5ed1912 memperbaiki versi pertama)
- [x] **Storage Engineer B**: Jalankan NameNode, DataNode, dan Spark di Docker Compose. Uji tulis dan baca satu tabel Delta kecil di HDFS.
  - Keluaran dan bukti: docker compose up menyalakan HDFS dan Spark, tabel Delta uji terbaca (common/spark.py, delta/uji_lingkungan.py, docs/bukti/uji_delta_lingkungan.log). Ditulis Project Lead karena Storage Engineer B belum melapor (D20)
- [x] **Performance Analyst**: Buat kerangka cek_roundtrip.py: hitung baris, kumpulan event_id, dan hash per baris dari 31 kolom asli, lalu bandingkan dengan CSV sumber.
  - Keluaran dan bukti: benchmark/cek_roundtrip.py (versi awal oleh Performance Analyst, diperketat Project Lead di D21), tests/test_roundtrip.py

**Selesai kalau: seluruh layanan menyala dengan satu perintah, profil data tercatat, dan aturan membaca CSV (multiLine, quote, escape, UTF-8, semua kolom teks) disepakati.**

## Laporan akhir hari (diisi Project Lead)

| Bagian | Isi |
|---|---|
| Yang selesai | Kelima tugas hari 1 punya bukti di branch `docs/keputusan-ulang`: versi terkunci dan terverifikasi, profil data sesuai acuan, smoke test Redis, uji Delta kecil di HDFS, dan pembanding round-trip. 34 uji di `tests/` lulus |
| Yang belum selesai | Pull request belum digabung ke `main`, sehingga centang di atas belum melewati aturan "setelah pull request digabung". Storage Engineer B baru menjalankan ulang `delta/uji_lingkungan.py` setelah itu (`docs/bukti/uji_delta_lingkungan_b.log`, LULUS) dan belum menulis tinjauan atas `common/spark.py` serta `delta/uji_lingkungan.py`. Layanan belum diuji dinyalakan dari nol di branch ini (konfigurasi sama dengan yang sudah diuji di `plan/reserve`) |
| Kendala | Storage Engineer B tidak ada kabar. Smoke test Redis versi pertama menghapus `glc:current` dan memakai kunci data sungguhan. Kerangka pembanding meloloskan ekspor yang kehilangan kolom, membawa kolom `tahun`, atau berisi baris kosong, dan uji unitnya menulis laporan ke `docs/bukti/` |
| Keputusan baru | D20 (Project Lead boleh menulis berkas peran lain di branch ini) dan D21 (pembanding diperketat, kontrak round-trip diubah) |
| Rencana hari berikutnya | Hari 2: `scripts/salin_ke_hdfs.py` dijalankan ulang karena HDFS kosong setelah Docker dihidupkan ulang, lalu `delta/muat_raw.py`, `parquet/muat_raw.py`, dan prototipe `redis/loader.py`. Storage Engineer B sudah mengerjakan `delta/muat_raw.py` dan `delta/baca_keluar.py`, jadi tinggal tinjauan tertulis atas berkas hari 1 |
| Status keseluruhan | Terlambat. Hari 1 selesai pada 30 Oktober 2026, dua hari setelah dimulai, dan Storage Engineer B perlu bantuan |
