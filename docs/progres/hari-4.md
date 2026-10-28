# Hari 4. Perbaikan selisih, muat ulang, dan uji asap

Tanggal: [isi tanggal]

Centang tugas setelah pull request digabung dan bukti ada. Pemilik tugas yang mencentang.

## Tugas

- [ ] **Project Lead dan QA**: Tulis README langkah dari nol: perintah menyalakan layanan, memuat data, dan menjalankan cek_roundtrip.
  - Keluaran dan bukti: README.md
- [ ] **Data Collection Engineer**: Tulis generator S2 (10x) dengan seed tetap, lalu uji pada sebagian salinan. Muat S2 sekali ke ketiga storage hanya kalau S1 sudah lulus. Kalau tidak sempat, generator tetap dikirim dan pemuatan S2 dikerjakan di UAS.
  - Keluaran dan bukti: scripts/data/generate.py, catatan hasil uji S2
- [ ] **Storage Engineer A**: Perbaiki selisih Redis dan uji muat ulang: menjalankan loader dua kali tidak menggandakan data (UNLINK sebelum tulis).
  - Keluaran dan bukti: Muat ulang aman, hitungan kunci tetap
- [ ] **Storage Engineer B**: Perbaiki selisih Delta dan uji muat ulang: menjalankan skrip dua kali tetap menghasilkan v0 dengan 11.033 baris.
  - Keluaran dan bukti: Riwayat Delta tetap sesuai rencana
- [ ] **Performance Analyst**: Uji asap baca: lookup event_id dan top 10 korban jiwa. Jawaban dari tiga storage harus sama. Waktu tidak dicatat.
  - Keluaran dan bukti: Log uji asap

**Selesai kalau: semua selisih dari hari 3 selesai, muat ulang aman, dan jawaban uji asap sama di tiga storage.**

## Laporan akhir hari (diisi Project Lead)

| Bagian | Isi |
|---|---|
| Yang selesai | |
| Yang belum selesai | |
| Kendala | |
| Keputusan baru | |
| Rencana hari berikutnya | |
| Status keseluruhan | Sesuai jadwal / terlambat / perlu bantuan |
