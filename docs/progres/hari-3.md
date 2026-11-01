# Hari 3. Data masuk ke Redis dan data keluar dari semua storage

Tanggal: 1 November 2026 (dikerjakan sebagian: tugas Performance Analyst belum ada)

Centang tugas setelah pull request digabung dan bukti ada. Pemilik tugas yang mencentang.

Catatan: centang Project Lead dan QA, Data Collection Engineer, Storage Engineer A, dan Storage Engineer B diberikan sebelum perubahan hari 3 digabung ke `main`, sama seperti hari 1 dan 2. Tugas Performance Analyst belum dikerjakan, sehingga syarat selesai hari ini belum terpenuhi untuk Parquet.

## Tugas

- [x] **Project Lead dan QA**: Pantau jadwal dan catat selisih yang ditemukan pada uji baca balik.
  - Keluaran dan bukti: Daftar selisih di docs/keputusan.md. Tiga baris: Delta tidak ada selisih, Redis tidak ada selisih, Parquet belum diuji karena ekspornya belum ada. Daftar ini harus dilengkapi lagi setelah Performance Analyst mengirim `parquet/baca_keluar.py`
- [x] **Data Collection Engineer**: Siapkan hash per baris dari CSV sumber sebagai acuan perbandingan, dan periksa 7 record multiline pada hasil ekspor.
  - Keluaran dan bukti: Berkas hash acuan, hasil pemeriksaan 7 record. `data/acuan/hash_baris_s1.csv` dan `scripts/hash_acuan.py` dibuat Gussairi pada 29 Oktober 2026. Pada 1 November 2026 Project Lead memperketat mode `periksa` (header harus tepat 31 kolom asli, baris kosong dan jumlah kolom salah menjadi GAGAL, 5 uji baru di `tests/test_hash_acuan.py`) karena alat lama meloloskan ekspor tanpa kolom `event_time`, dengan kolom `tahun`, atau dengan baris kosong (D19, D20). Hasil di `docs/bukti/periksa_hash_acuan.log`: ekspor Delta dan ekspor Redis masing-masing 11.033 record cocok dan 7 dari 7 record multiline utuh. Ekspor Parquet belum diperiksa karena belum ada
- [x] **Storage Engineer A**: Selesaikan loader dari Delta v0: tulis HASH per kejadian dan sorted set, lalu SET glc:current 0. Tulis redis/ekspor.py yang membaca semua HASH dan menulis CSV.
  - Keluaran dan bukti: 11.033 HASH, sorted set 9.648 anggota, ekspor CSV Redis. Ditulis Project Lead pada 1 November 2026 karena Storage Engineer A belum melapor (D20). `redis/loader.py` dan `redis/ekspor.py`, bukti `docs/bukti/muat_redis.log`, `docs/bukti/ekspor_redis.log`, dan `docs/bukti/roundtrip_redis.md` (LULUS). Delapan kerusakan buatan terdeteksi dan data bertahan setelah container Redis dimulai ulang. Pemilik tetap perlu meninjau
- [x] **Storage Engineer B**: Tulis delta/baca_keluar.py: baca versionAsOf 0, ekspor 31 kolom asli ke CSV, lalu jalankan DESCRIBE HISTORY.
  - Keluaran dan bukti: Ekspor CSV Delta, riwayat satu commit. `delta/baca_keluar.py` oleh dhimas-ananda pada 30 Oktober 2026, bukti `docs/bukti/baca_keluar_delta.log` dan `docs/bukti/roundtrip_delta.md`. Project Lead menjalankan ulang di Compose pada 1 November 2026: riwayat satu commit WRITE (v0), 21 file, 11.033 baris, round-trip LULUS. Petunjuk `stop` lalu `start` di `delta/catatan.md` dikoreksi karena terbukti menghapus HDFS
- [ ] **Performance Analyst**: Tulis parquet/baca_keluar.py dan jalankan cek_roundtrip.py pada ketiga hasil ekspor.
  - Keluaran dan bukti: Laporan cek_roundtrip untuk Delta, Parquet, dan Redis

**Selesai kalau: ketiga storage menghasilkan ekspor CSV dan setiap ekspor lulus cek_roundtrip, atau selisihnya sudah dicatat beserta penyebabnya.**

## Laporan akhir hari (diisi Project Lead)

| Bagian | Isi |
|---|---|
| Yang selesai | Delta dan Redis menghasilkan ekspor CSV dan keduanya LULUS `cek_roundtrip.py` (pemeriksaan 0 sampai 7) dan `hash_acuan.py periksa` (11.033 cocok, 7 dari 7 record multiline utuh). Pemuat Redis final dari Delta `versionAsOf 0` dan `redis/ekspor.py` selesai, `glc:current` = 0 ditulis paling akhir setelah verifikasi data. Isi Redis sama dengan CSV asli, delapan kerusakan buatan terdeteksi, dan data bertahan setelah container Redis dimulai ulang. Daftar selisih di `docs/keputusan.md` terisi: Delta dan Redis tidak ada selisih |
| Yang belum selesai | Tugas Performance Analyst: `parquet/baca_keluar.py`, ekspor Parquet, `cek_roundtrip.py` untuk Parquet, dan pemeriksaan hash acuan pada ekspor Parquet. Karena itu syarat selesai hari 3 belum terpenuhi untuk Parquet dan baris Parquet di daftar selisih tertulis "belum diuji". Perubahan hari 3 belum digabung ke `main`. Tinjauan pemilik atas `redis/loader.py`, `redis/ekspor.py`, dan perbaikan `hash_acuan.py` belum ada |
| Kendala | Storage Engineer A dan Data Collection Engineer tidak melapor, sehingga tugas hari 3 mereka ditulis atau diperbaiki Project Lead (D20). Alat hash acuan lama meloloskan tiga jenis ekspor rusak (kolom hilang, kolom `tahun`, baris kosong) dan baru dikenali saat diuji. Petunjuk `docker compose stop` lalu `start` di `delta/catatan.md` ternyata salah: NameNode memformat ulang HDFS setiap dinyalakan dan DataNode keluar dengan `Incompatible clusterIDs`. `delta/catatan.md`, `docker/README.md`, dan `docs/versi.md` dikoreksi. Ekspor Redis tidak identik byte dengan CSV sumber (urutan baris dan penulisan kutip berbeda), tetapi sama secara isi menurut kontrak round-trip |
| Keputusan baru | Tidak ada nomor keputusan baru. D22 diterapkan pada pemuat final: `glc:current` ditulis paling akhir hanya kalau verifikasi data lulus, dan `ekspor.py` menolak tanpa penanda itu |
| Rencana hari berikutnya | Hari 4: Performance Analyst menyelesaikan Parquet (`baca_keluar.py`, round-trip, hash acuan) dan uji asap. Daftar selisih dilengkapi untuk Parquet. Catatan uji muat ulang resmi Redis dan Delta (tiga kali muat Redis sudah tercatat di `docs/bukti/muat_redis.log`). Project Lead menulis README langkah dari nol, termasuk peringatan bahwa isi HDFS hilang setelah `stop` lalu `start`. Data Collection Engineer melengkapi `docs/data.md` |
| Status keseluruhan | Terlambat. Hari 3 baru selesai untuk Delta dan Redis pada 1 November 2026, dan Parquet belum |
