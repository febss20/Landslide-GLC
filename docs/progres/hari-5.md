# Hari 5. Verifikasi dan penutupan UTS

Tanggal: 1 November 2026

Centang tugas setelah pull request digabung dan bukti ada. Pemilik tugas yang mencentang.

Catatan: centang Performance Analyst, Data Collection Engineer, Storage Engineer A, dan Storage Engineer B diberikan sebelum perubahan hari 5 digabung ke `main`, sama seperti hari sebelumnya. Dokumen ketiganya disusun ulang Project Lead karena pemiliknya belum melapor (D20). Dokumentasi Performance Analyst masuk lewat komit `4d30581` dan diperbaiki Project Lead (D20). Gate 1, catatan AI generatif, dan tag git sengaja belum dikerjakan pada putaran ini.

## Tugas

- [ ] **Project Lead dan QA**: Kumpulkan bukti untuk gate (bagian E), tulis ringkasan progres UTS satu halaman, catat bagian yang dibantu AI generatif, dan beri tag git uts-siap-uji.
  - Keluaran dan bukti: Ringkasan UTS, tag git. Belum dicentang karena belum lengkap. Sudah: bukti gate dikumpulkan dan diperiksa ulang (`docs/bukti/verifikasi_gate_uts.log`), gate 3 sampai 7 dan 9 dicentang di `docs/gate-uts.md` (jadi 8 dari 9 terpenuhi), ringkasan satu halaman di `docs/ringkasan-uts.md`, `docs/risiko.md` diperbarui, dan teks usang di `docker/README.md` diperbaiki. Belum: gate 1 (menunggu anggota lain), catatan bagian yang dibantu AI generatif, dan tag `uts-siap-uji`. "Bagian E" ada di GDocs kelompok dan tidak bisa diperiksa dari repositori
- [x] **Data Collection Engineer**: Bekukan data: checksum CSV, daftar 7 record multiline, dan catatan profil. Tulis bagian dataset untuk laporan UTS.
  - Keluaran dan bukti: docs/data.md final, bagian dataset. Ditulis Project Lead karena Data Collection Engineer belum melapor (D20). Bagian 8 baru memuat pembekuan data: SHA-256 lokal dan HDFS identik (dihitung ulang 1 November 2026), struktur 11.033 record, 7 record multiline, hash acuan, dan profil 55 dari 55 pemeriksaan SESUAI. Bagian 5 (bagian dataset untuk laporan) tidak lagi berstatus draf dan memuat pembuktian data masuk dan keluar. Pemilik perlu meninjau
- [x] **Storage Engineer A**: Dokumentasikan kunci Redis dan cara menjalankan loader. Tulis bagian Redis untuk laporan.
  - Keluaran dan bukti: redis/kunci.md final, bagian Redis. Ditulis Project Lead karena Storage Engineer A belum melapor (D20). `redis/kunci.md` berstatus final untuk UTS, hasil verifikasi memuat uji asap dan pemeriksaan gate, dan bagian akhirnya "Bagian Redis untuk laporan UTS" siap disalin. Bagian itu tidak memuat pemetaan ke kategori Tugas 1 karena rujukannya ada di tab Rancangan GDocs. Pemilik perlu meninjau
- [x] **Storage Engineer B**: Dokumentasikan muat Delta v0 dan cara membaca balik. Tulis bagian Delta Lake untuk laporan.
  - Keluaran dan bukti: Catatan Delta final, bagian Delta. `delta/catatan.md` oleh dhimas-ananda (30 Oktober 2026) dengan bagian 8 untuk laporan. Pada 1 November 2026 Project Lead memperbarui status menjadi final, mencatat perbaikan `muat_raw.py`, menambah hasil uji asap, dan melengkapi bagian 8 dengan penolakan muat ulang serta penjelasan SHA-256 ekspor. Storage Engineer B perlu meninjau perubahan itu
- [x] **Performance Analyst**: Dokumentasikan jalur baseline dan cek_roundtrip. Pastikan folder results tidak berisi angka kinerja resmi.
  - Keluaran dan bukti: Dokumentasi baseline, results bersih. `parquet/README.md`, `benchmark/README.md`, dan `benchmark/periksa_penutupan.py` oleh Helmi Shidqi (komit `4d30581`). Project Lead meninjau dan menjalankan semua langkah di README Parquet (ukuran 4,1 MB, 21 file `.snappy.parquet`, kode keluar tiap situasi muat ulang, ekspor, round-trip LULUS), lalu memperbaiki: petunjuk `stop` dan `start` yang salah, pemeriksa penutupan yang hanya membaca baris kesimpulan (kini memeriksa isi laporan, uji asap, opsi baca, dan kesegaran bukti, serta punya opsi `--jalankan-ulang` untuk menjalankan ulang storage, dengan 42 uji, bukti `docs/bukti/periksa_penutupan.log`), klaim gate yang tidak konsisten, klaim `multiLine` yang belum diuji (terbukti: Spark tidak gagal walau `FAILFAST`, `docs/bukti/uji_tanpa_multiline.log`), dan header log uji asap yang tertimpa. `results/` hanya berisi `.gitkeep`. Klaim bahwa Rancangan menetapkan Snappy tetap tidak bisa diperiksa dari repositori. Performance Analyst perlu membaca perubahan itu
- [ ] **Semua anggota**: Satu anggota di luar pemilik skrip menjalankan seluruh alur dari clone baru sampai cek_roundtrip lulus.
  - Keluaran dan bukti: Catatan uji ulang dari nol

**Selesai kalau: seluruh syarat pada bagian E terpenuhi.**

## Laporan akhir hari (diisi Project Lead)

| Bagian | Isi |
|---|---|
| Yang selesai | Gate 2 sampai 9 terpenuhi (8 dari 9) dan buktinya diperiksa ulang pada 1 November 2026: profil 55 dari 55 SESUAI, SHA-256 CSV lokal dan HDFS sama, Delta satu commit `WRITE` 11.033 baris, Parquet memakai `baca_csv_mentah` yang sama dengan Delta, Redis 11.033 HASH dan 9.648 anggota dan `glc:current` = 0, round-trip dan hash acuan tiga ekspor LULUS, `results/` hanya `.gitkeep`, 81 uji unit lulus. Ringkasan UTS satu halaman, risiko, dan dokumen final `data.md`, `redis/kunci.md`, `delta/catatan.md`, serta dokumentasi baseline Parquet dan `benchmark/` selesai |
| Yang belum selesai | Gate 1 (anggota lain menjalankan README dari clone baru). Tag `uts-siap-uji`, yang baru boleh diberikan setelah seluruh gate terpenuhi dan perubahan digabung ke `main`. Catatan bagian yang dibantu AI generatif. Tinjauan pemilik atas pekerjaan yang ditulis Project Lead (daftar di `docs/ringkasan-uts.md`). Pemeriksaan "bagian E" di GDocs |
| Kendala | Storage Engineer A dan Data Collection Engineer tidak melapor sampai akhir. Gate 1 butuh anggota lain dan komputer lain. Semua bukti berasal dari satu komputer (Windows 11, Docker Desktop). Dokumentasi Performance Analyst masuk dengan petunjuk pemulihan HDFS yang salah, pemeriksa penutupan yang terlalu longgar (lolos walau tabel laporan berisi GAGAL), dan klaim yang belum diuji. Laporan `docs/bukti/roundtrip_*.md` milik Performance Analyst dibuat pada jam berbeda dan sebelum perbaikan terakhir, sehingga hasil ulangnya ditaruh di `verifikasi_gate_uts.log` dan laporan lama tidak ditimpa |
| Keputusan baru | Tidak ada nomor keputusan baru. Gate dicentang Project Lead berdasarkan bukti, dan tag tidak diberikan selama gate 1 terbuka |
| Rencana hari berikutnya | Tentukan anggota di luar pemilik skrip untuk gate 1 dan catat hasilnya di `docs/bukti/`. Pemilik Redis, Data Collection Engineer, Storage Engineer B, dan Performance Analyst meninjau dokumen yang disusun ulang atau diperbaiki. Setelah itu centang gate 1, gabungkan ke `main`, dan beri tag `uts-siap-uji`. Putuskan nomor D20 sampai D23 yang berbeda dari `plan/reserve` dan aturan penamaan branch |
| Status keseluruhan | Perlu bantuan. Pekerjaan teknis selesai dan terbukti, tetapi gate 1 butuh anggota lain dan semua pemilik perlu meninjau perubahan |
