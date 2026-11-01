# Hari 3. Data masuk ke Redis dan data keluar dari semua storage

Tanggal: 1 November 2026

Centang tugas setelah pull request digabung dan bukti ada. Pemilik tugas yang mencentang.

Catatan: centang semua peran diberikan sebelum perubahan hari 3 digabung ke `main`, sama seperti hari 1 dan 2. Skrip Performance Analyst masuk lewat komit `b5b302c`, dan bukti yang kurang (log baca balik Parquet, hash acuan Parquet, uji gagal) dilengkapi Project Lead.

## Tugas

- [x] **Project Lead dan QA**: Pantau jadwal dan catat selisih yang ditemukan pada uji baca balik.
  - Keluaran dan bukti: Daftar selisih di docs/keputusan.md. Tiga baris: Delta, Redis, dan Parquet tidak ada selisih
- [x] **Data Collection Engineer**: Siapkan hash per baris dari CSV sumber sebagai acuan perbandingan, dan periksa 7 record multiline pada hasil ekspor.
  - Keluaran dan bukti: Berkas hash acuan, hasil pemeriksaan 7 record. `data/acuan/hash_baris_s1.csv` dan `scripts/hash_acuan.py` dibuat Gussairi pada 29 Oktober 2026. Pada 1 November 2026 Project Lead memperketat mode `periksa` (header harus tepat 31 kolom asli, baris kosong dan jumlah kolom salah menjadi GAGAL, 5 uji baru di `tests/test_hash_acuan.py`) karena alat lama meloloskan ekspor tanpa kolom `event_time`, dengan kolom `tahun`, atau dengan baris kosong (D19, D20). Hasil di `docs/bukti/periksa_hash_acuan.log`: ekspor Delta dan ekspor Redis masing-masing 11.033 record cocok dan 7 dari 7 record multiline utuh. Ekspor Parquet juga cocok 11.033 record dan 7 dari 7 record multiline utuh (bagian 4 log yang sama), dan ekspor Parquet yang dirusak satu record dinyatakan GAGAL
- [x] **Storage Engineer A**: Selesaikan loader dari Delta v0: tulis HASH per kejadian dan sorted set, lalu SET glc:current 0. Tulis redis/ekspor.py yang membaca semua HASH dan menulis CSV.
  - Keluaran dan bukti: 11.033 HASH, sorted set 9.648 anggota, ekspor CSV Redis. Ditulis Project Lead pada 1 November 2026 karena Storage Engineer A belum melapor (D20). `redis/loader.py` dan `redis/ekspor.py`, bukti `docs/bukti/muat_redis.log`, `docs/bukti/ekspor_redis.log`, dan `docs/bukti/roundtrip_redis.md` (LULUS). Delapan kerusakan buatan terdeteksi dan data bertahan setelah container Redis dimulai ulang. Pemilik tetap perlu meninjau
- [x] **Storage Engineer B**: Tulis delta/baca_keluar.py: baca versionAsOf 0, ekspor 31 kolom asli ke CSV, lalu jalankan DESCRIBE HISTORY.
  - Keluaran dan bukti: Ekspor CSV Delta, riwayat satu commit. `delta/baca_keluar.py` oleh dhimas-ananda pada 30 Oktober 2026, bukti `docs/bukti/baca_keluar_delta.log` dan `docs/bukti/roundtrip_delta.md`. Project Lead menjalankan ulang di Compose pada 1 November 2026: riwayat satu commit WRITE (v0), 21 file, 11.033 baris, round-trip LULUS. Petunjuk `stop` lalu `start` di `delta/catatan.md` dikoreksi karena terbukti menghapus HDFS
- [x] **Performance Analyst**: Tulis parquet/baca_keluar.py dan jalankan cek_roundtrip.py pada ketiga hasil ekspor.
  - Keluaran dan bukti: Laporan cek_roundtrip untuk Delta, Parquet, dan Redis. `parquet/baca_keluar.py` oleh Helmi Shidqi (komit `b5b302c`), laporan `docs/bukti/roundtrip_delta.md`, `docs/bukti/roundtrip_parquet.md`, dan `docs/bukti/roundtrip_redis.md`, ketiganya LULUS. Project Lead meninjau dan menjalankan ulang pada 1 November 2026: ekspor 11.033 record, round-trip LULUS 0 sampai 7, hash acuan 11.033 cocok dan 7 dari 7 multiline utuh, ekspor yang dirusak GAGAL. Log di `docs/bukti/baca_keluar_parquet.log`. Project Lead menambah pesan jelas bila Parquet tidak ada, jalur `--keluaran` relatif jadi mutlak, pemeriksaan tepat satu `part-*.csv`, dan pencarian CR pada pemeriksaan multiline. Performance Analyst perlu membaca perubahan itu

**Selesai kalau: ketiga storage menghasilkan ekspor CSV dan setiap ekspor lulus cek_roundtrip, atau selisihnya sudah dicatat beserta penyebabnya.**

## Laporan akhir hari (diisi Project Lead)

| Bagian | Isi |
|---|---|
| Yang selesai | Delta, Redis, dan Parquet menghasilkan ekspor CSV dan ketiganya LULUS `cek_roundtrip.py` (pemeriksaan 0 sampai 7) dan `hash_acuan.py periksa` (11.033 cocok, 7 dari 7 record multiline utuh). Pemuat Redis final dari Delta `versionAsOf 0` dan `redis/ekspor.py` selesai, `glc:current` = 0 ditulis paling akhir setelah verifikasi data. Isi Redis sama dengan CSV asli, delapan kerusakan buatan terdeteksi, dan data bertahan setelah container Redis dimulai ulang. Daftar selisih di `docs/keputusan.md` terisi: Delta, Redis, dan Parquet tidak ada selisih. Syarat selesai hari 3 terpenuhi untuk ketiga storage |
| Yang belum selesai | Perubahan hari 3 belum digabung ke `main`. Tinjauan pemilik atas `redis/loader.py`, `redis/ekspor.py`, perbaikan `hash_acuan.py`, dan perbaikan `parquet/baca_keluar.py` belum ada. Laporan `docs/bukti/roundtrip_parquet.md` dibuat Performance Analyst sebelum perbaikan kecil pada skrip, dan hasilnya diulang di `docs/bukti/baca_keluar_parquet.log` |
| Kendala | Storage Engineer A dan Data Collection Engineer tidak melapor, sehingga tugas hari 3 mereka ditulis atau diperbaiki Project Lead (D20). Alat hash acuan lama meloloskan tiga jenis ekspor rusak (kolom hilang, kolom `tahun`, baris kosong) dan baru dikenali saat diuji. Petunjuk `docker compose stop` lalu `start` di `delta/catatan.md` ternyata salah: NameNode memformat ulang HDFS setiap dinyalakan dan DataNode keluar dengan `Incompatible clusterIDs`. `delta/catatan.md`, `docker/README.md`, dan `docs/versi.md` dikoreksi. SHA-256 ekspor ketiga storage berbeda dari CSV sumber karena urutan record berbeda. Catatan awal yang menyebut penulisan kutip berbeda salah, dan sudah dikoreksi pada hari 4 setelah penelusuran byte (`docs/bukti/telusur_ekspor.log`). Isi sel sama menurut kontrak round-trip. Skrip Parquet masuk tanpa log jalannya dan tanpa hash acuan, serta berhenti dengan jejak galat mentah bila Parquet tidak ada di HDFS. Hal itu dilengkapi dan diperbaiki Project Lead |
| Keputusan baru | Tidak ada nomor keputusan baru. D22 diterapkan pada pemuat final: `glc:current` ditulis paling akhir hanya kalau verifikasi data lulus, dan `ekspor.py` menolak tanpa penanda itu |
| Rencana hari berikutnya | Hari 4: Performance Analyst menjalankan uji asap dan membaca perbaikan pada `parquet/baca_keluar.py`. Catatan uji muat ulang resmi Redis dan Delta (tiga kali muat Redis sudah tercatat di `docs/bukti/muat_redis.log`). Project Lead menulis README langkah dari nol, termasuk peringatan bahwa isi HDFS hilang setelah `stop` lalu `start`. Data Collection Engineer melengkapi `docs/data.md` |
| Status keseluruhan | Terlambat. Hari 3 selesai untuk ketiga storage pada 1 November 2026 |
