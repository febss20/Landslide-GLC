# Hari 4. Perbaikan selisih, muat ulang, dan uji asap

Tanggal: 1 November 2026

Centang tugas setelah pull request digabung dan bukti ada. Pemilik tugas yang mencentang.

Catatan: centang Project Lead dan QA, Data Collection Engineer, Storage Engineer A, dan Storage Engineer B diberikan sebelum perubahan hari 4 digabung ke `main`, sama seperti hari sebelumnya. Skrip uji asap Performance Analyst masuk lewat komit `e650048`, dan bukti pelengkapnya (uji gagal serta pembanding terhadap CSV) ditambah Project Lead.

## Tugas

- [x] **Project Lead dan QA**: Tulis README langkah dari nol: perintah menyalakan layanan, memuat data, dan menjalankan cek_roundtrip.
  - Keluaran dan bukti: README.md. Ditulis ulang: prasyarat, enam langkah (nyalakan, salin CSV, muat tiga storage, ekspor, round-trip dan hash acuan, uji unit), tabel muat ulang, dan pemulihan bila isi HDFS hilang. Urutannya dijalankan dari `docker compose down` sampai uji unit pada 1 November 2026, semua langkah LULUS, log `docs/bukti/uji_readme_dari_nol.log`. Itu uji Project Lead sendiri di satu komputer. Gate 1 menunggu anggota lain mencobanya pada hari 5
- [x] **Data Collection Engineer**: Bantu menelusuri selisih round-trip dari hari 3 yang berkaitan dengan data (hash acuan, 7 record multiline, nilai kosong) dan lengkapi docs/data.md. S2 tidak dikerjakan di UTS (keputusan D16).
  - Keluaran dan bukti: Catatan penelusuran di docs/keputusan.md, docs/data.md lengkap. Ditulis Project Lead karena Data Collection Engineer belum melapor (D20). Tidak ada selisih data pada hash acuan, 7 record multiline, dan nilai kosong. SHA-256 ekspor berbeda dari CSV sumber hanya karena urutan record (`scripts/telusur_ekspor.py`, 8 uji di `tests/test_telusur_ekspor.py`, bukti `docs/bukti/telusur_ekspor.log`). Catatan penelusuran ada di bagian baru `docs/keputusan.md`, bagian 6 baru di `docs/data.md`, dan satu klaim salah di `docs/progres/hari-3.md` dikoreksi. Pemilik perlu meninjau
- [x] **Storage Engineer A**: Perbaiki selisih Redis dan uji muat ulang: menjalankan loader dua kali tidak menggandakan data (UNLINK sebelum tulis).
  - Keluaran dan bukti: Muat ulang aman, hitungan kunci tetap. Ditulis Project Lead karena Storage Engineer A belum melapor (D20). Tidak ada selisih Redis. Dua kali muat dari Delta tetap 11.033 HASH, 9.648 anggota, 11.035 kunci. HASH dan anggota sorted set palsu hilang, kunci `glc:smoke:uji_h4` di luar awalan tetap ada, dan Delta yang tidak ada membuat pemuat berhenti tanpa mengubah Redis. Bukti `docs/bukti/muat_ulang_redis.log`. Pemilik perlu meninjau
- [x] **Storage Engineer B**: Perbaiki selisih Delta dan uji muat ulang: menjalankan skrip dua kali tetap menghasilkan v0 dengan 11.033 baris.
  - Keluaran dan bukti: Riwayat Delta tetap sesuai rencana. Uji dua kali `--muat-ulang` oleh dhimas-ananda (`docs/bukti/muat_ulang_delta.log`, 30 Oktober 2026) benar tetapi belum lengkap. Project Lead melengkapinya pada 1 November 2026: penolakan muat tanpa `--muat-ulang` (kode 2), ekspor, round-trip, dan hash acuan sesudah tiap muat ulang, serta satu cacat kode yang diperbaiki di `delta/muat_raw.py`: CSV mentah diperiksa sebelum tabel dihapus. Versi lama terbukti menghapus tabel lalu gagal. Riwayat tetap satu commit `WRITE` (v0). Bukti `docs/bukti/muat_ulang_delta_hari4.log`, catatan di `delta/catatan.md`. Pemilik perlu meninjau
- [x] **Performance Analyst**: Uji asap baca: lookup event_id dan top 10 korban jiwa. Jawaban dari tiga storage harus sama. Waktu tidak dicatat.
  - Keluaran dan bukti: Log uji asap. `benchmark/uji_asap.py`, `tests/test_uji_asap.py` (15 uji), dan `docs/bukti/uji_asap.log` oleh Helmi Shidqi (komit `e650048`): lookup 4924, 955, 10979, 236 sama di tiga storage dan top 10 sama (4924=5000 sampai 10029=312), KESIMPULAN LULUS. Project Lead menjalankan ulang, memeriksa jawaban terhadap CSV sumber (top 10 dan jumlah kolom terisi sama), dan merusak Redis lima cara (judul diubah, `fatality_count` di HASH diubah, skor sorted set diubah, skor diturunkan, HASH dihapus), semuanya GAGAL dengan penyebab yang tepat. Sesudah Redis dipulihkan hasilnya LULUS lagi. Bukti `docs/bukti/uji_asap_negatif.log`. Aturan seri di batas top 10 belum terbukti pada data nyata karena data tidak punya seri di batas

**Selesai kalau: semua selisih dari hari 3 selesai, muat ulang aman, dan jawaban uji asap sama di tiga storage.**

## Laporan akhir hari (diisi Project Lead)

| Bagian | Isi |
|---|---|
| Yang selesai | Tidak ada selisih yang perlu diperbaiki pada data: Delta, Parquet, dan Redis lulus round-trip dan hash acuan sejak hari 3. Muat ulang Delta dan Redis aman dan terbukti dua kali, termasuk penolakan, sumber hilang, dan hitungan kunci tetap. Penelusuran SHA-256 ekspor menemukan penyebab tunggal, urutan record. README langkah dari nol ditulis dan seluruh urutannya LULUS dari `docker compose down` sampai uji unit (66 uji, sebelum langkah uji asap ditambahkan, yang dijalankan terpisah). Uji asap tiga storage LULUS dan terbukti bisa gagal. Bukti gate 7 untuk Delta dan Redis sudah ada. Syarat selesai hari 4 terpenuhi |
| Yang belum selesai | Perubahan hari 3 dan 4 belum digabung ke `main`. Tinjauan pemilik atas `delta/muat_raw.py`, `scripts/telusur_ekspor.py`, `docs/data.md`, `redis/loader.py`, dan `redis/ekspor.py` belum ada. Gate 1 menunggu anggota lain menjalankan README dari nol, termasuk langkah uji asap yang baru ditambahkan |
| Kendala | Data Collection Engineer dan Storage Engineer A tidak melapor, sehingga tugas mereka ditulis Project Lead (D20). Cacat di `delta/muat_raw.py` lolos dari uji hari 2 sampai 4 karena uji muat ulang hanya memakai jalur sukses. Catatan hari 3 yang menyebut perbedaan penulisan kutip pada ekspor Redis ternyata salah dan dikoreksi setelah ekspor dibandingkan pada tingkat byte. Semua uji hanya dijalankan di satu komputer |
| Keputusan baru | Tidak ada nomor keputusan baru. Hasil penelusuran dicatat di bagian "Penelusuran selisih round-trip (hari 4)" pada `docs/keputusan.md`. Berkas ekspor tidak harus identik byte dengan CSV sumber. Pembuktian sama isi tetap `cek_roundtrip.py` dan `hash_acuan.py periksa` |
| Rencana hari berikutnya | Hari 5: Storage Engineer A dan B menulis catatan final (`redis/kunci.md`, `delta/catatan.md`) dan bagian laporan. Anggota lain menjalankan README dari nol untuk gate 1. Project Lead memeriksa semua gate di `docs/gate-uts.md`, termasuk gate 9 (`results/` kosong), dan menutup tinjauan pemilik |
| Status keseluruhan | Terlambat. Hari 4 selesai untuk semua peran pada 1 November 2026 |
