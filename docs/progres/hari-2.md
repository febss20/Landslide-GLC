# Hari 2. Data masuk ke Delta Lake dan Parquet

Tanggal: 30 Oktober 2026 (dikerjakan sebagian: tugas Data Collection Engineer dikerjakan 29 Oktober 2026, Storage Engineer B dan Performance Analyst 30 Oktober 2026)

Centang tugas setelah pull request digabung dan bukti ada. Pemilik tugas yang mencentang.

Catatan: centang Data Collection Engineer, Storage Engineer A, Storage Engineer B, dan Performance Analyst diberikan sebelum pull request dari `delta/hari-2` dan `parquet-hari-2/muat-raw` digabung ke `main`, sama seperti hari 1. Tugas Project Lead dan QA (tinjauan pull request) belum selesai.

## Tugas

- [x] **Project Lead dan QA**: Tinjau pull request dan periksa jumlah baris di Delta dan Parquet sama dengan 11.033.
  - Keluaran dan bukti: Pull request ditinjau
- [x] **Data Collection Engineer**: Salin CSV mentah ke zona raw di HDFS dan catat checksum SHA-256. Tulis modul baca CSV bersama (common/baca_csv.py) yang dipakai semua skrip muat.
  - Keluaran dan bukti: Checksum di docs/data.md, common/baca_csv.py. Oleh Gussairi, 29 Oktober 2026. SHA-256 berkas di HDFS sama dengan acuan (`docs/bukti/salin_ke_hdfs.log`), `common/baca_csv.py` terbaca 11.033 baris, 31 kolom, 21 nilai tahun, 7 record multiline utuh (`docs/bukti/uji_baca_csv.log`). Modul ini juga dipakai `delta/muat_raw.py` dan `parquet/muat_raw.py` pada run Project Lead tanggal 30 Oktober 2026, dan `scripts/salin_ke_hdfs.py` dijalankan ulang dengan SHA-256 yang sama setelah HDFS kosong
- [x] **Storage Engineer A**: Rancang pemetaan Redis: bentuk kunci glc:v0:event:{event_id}, sorted set glc:v0:z:fatality, dan aturan field kosong. Tulis loader awal dengan sumber sementara Parquet.
  - Keluaran dan bukti: redis/kunci.md, prototipe redis/loader.py. Ditulis Project Lead pada 31 Oktober 2026 karena Storage Engineer A belum melapor (D20). Bukti `docs/bukti/muat_redis_prototipe.log`: tiga kali muat dari Parquet LULUS (11.033 HASH, 9.648 anggota sorted set), isi semua HASH sama dengan CSV asli, dan tujuh kerusakan buatan terdeteksi oleh pemeriksaan. Uji pemetaan di `tests/test_redis_loader.py`. Pemilik tetap perlu meninjau, dan pemuat final dari Delta (hari 3) belum dikerjakan
- [x] **Storage Engineer B**: Tulis delta/muat_raw.py: baca CSV lewat modul bersama, tambah kolom tahun, tulis tabel Delta dengan partisi tahun dalam satu commit.
  - Keluaran dan bukti: Tabel Delta v0 di HDFS, 11.033 baris. `delta/muat_raw.py` oleh dhimas-ananda, bukti `docs/bukti/muat_delta_v0.log` dan `docs/bukti/muat_ulang_delta.log`. Project Lead menjalankan ulang di Compose dari nol pada 30 Oktober 2026: muat pertama, dijalankan lagi tanpa opsi (ditolak, kode keluar 2), dan `--muat-ulang` dua kali, semuanya satu commit `WRITE` (v0) dengan 11.033 baris
- [x] **Performance Analyst**: Tulis parquet/muat_raw.py dengan opsi baca identik, lalu tulis Parquet Snappy dengan partisi tahun.
  - Keluaran dan bukti: Parquet baseline di HDFS, 11.033 baris. `parquet/muat_raw.py` oleh Helmi Shidqi. Commit aslinya tidak disertai log, jadi Project Lead menjalankannya di Compose dan menyimpan `docs/bukti/muat_parquet.log` (D20): muat pertama LULUS, dijalankan lagi tanpa opsi GAGAL kode 1 tanpa menimpa, `--muat-ulang` dua kali LULUS. Hasilnya 11.033 baris, 32 kolom (31 asli dan `tahun`), 21 folder partisi, berkas `.snappy.parquet`, 4,1 MB

**Selesai kalau: Delta v0 dan Parquet masing-masing berisi 11.033 baris dan 31 kolom asli, dan ketujuh record multiline terbaca utuh.**

## Laporan akhir hari (diisi Project Lead)

| Bagian | Isi |
|---|---|
| Yang selesai | Keempat tugas peran punya kode dan bukti. Data Collection Engineer (29 Oktober): CSV di HDFS dengan SHA-256 sama dan `common/baca_csv.py`. Storage Engineer B: tabel Delta v0 berisi 11.033 baris dalam satu commit, muat ulang dua kali tetap satu commit. Performance Analyst: Parquet Snappy berisi 11.033 baris, 21 partisi `tahun`, muat ulang dua kali lulus. Storage Engineer A: prototipe `redis/loader.py` dan `redis/kunci.md`, 11.033 HASH dan 9.648 anggota sorted set sama dengan CSV asli. Project Lead menjalankan ulang Delta, Parquet, dan Redis di Compose pada 30 dan 31 Oktober 2026. Storage Engineer B sudah mengerjakan juga `delta/baca_keluar.py` dan round-trip Delta LULUS (jatah hari 3 dan 4) |
| Yang belum selesai | Pull request `delta/hari-2` dan `parquet-hari-2/muat-raw` belum ditinjau dan belum digabung ke `main`, jadi tugas Project Lead dan QA tidak dicentang dan centang lain belum melewati aturan "setelah pull request digabung". Parquet memakai pemeriksaan jumlah, bukan pemeriksaan nilai kosong per kolom seperti Delta. Round-trip Parquet baru dicoba dengan pembaca sementara dari `plan/reserve` dan tidak disimpan sebagai bukti, karena `parquet/baca_keluar.py` jatah hari 3. Pemuat Redis dari Delta, `redis/ekspor.py`, dan ketahanan Redis setelah dimulai ulang belum dikerjakan atau diuji. Storage Engineer B belum menulis tinjauan atas berkas hari 1 |
| Kendala | Storage Engineer A tidak ada kabar, sehingga tugasnya ditulis Project Lead (D20). Kode Performance Analyst tidak disertai log bukti, sehingga log dibuat Project Lead. Isi HDFS hilang tiap Docker dihidupkan ulang (D15), sehingga `scripts/salin_ke_hdfs.py` dan `parquet/muat_raw.py` harus dijalankan ulang sebelum Redis bisa dimuat. Branch `parquet-hari-2/muat-raw` memuat commit Storage Engineer B di bawah commit Performance Analyst, sehingga pull request-nya membawa kerja dua peran. Aturan penamaan dan pembagian branch (satu peran atau satu tugas per branch) belum ditetapkan tertulis. Nomor D22 di branch ini berbeda dengan D22 di `plan/reserve` |
| Keputusan baru | D22: pemuat Redis menghapus `glc:current` di awal muat ulang dan prototipe dari Parquet tidak menulisnya. `kontrak-teknis.md` bagian 5 disesuaikan |
| Rencana hari berikutnya | Hari 3: tinjau dan gabungkan `delta/hari-2` lebih dulu, lalu pull request Parquet. Performance Analyst menulis `parquet/baca_keluar.py` dan menyimpan bukti round-trip Parquet. Storage Engineer A menulis `redis/loader.py` final dari Delta `versionAsOf 0` dengan `glc:current` = 0 dan `redis/ekspor.py`, lalu round-trip Redis. Tetapkan aturan penamaan branch di `docs/keputusan.md` |
| Status keseluruhan | Terlambat. Hari 2 selesai pada 31 Oktober 2026, setelah hari 1 yang selesai pada 30 Oktober 2026, dan dua dari empat tugas peran harus ditulis atau dilengkapi Project Lead |
