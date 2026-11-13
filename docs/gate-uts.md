# Syarat lulus UTS (gate)

Diperiksa Project Lead pada hari 5. Centang hanya kalau bukti ada di repositori.

| Lulus | No | Syarat | Bukti | Diperiksa oleh |
|---|---|---|---|---|
| [x] | 1 | Repositori dapat dijalankan dari nol dari clone baru `main` (diubah oleh D29, semula oleh anggota lain) | README dan `docs/bukti/uji_gate1_clone_baru.log` | Project Lead |
| [x] | 2 | Profil data sesuai Rancangan: 11.033 record, 31 kolom, 7 record multiline | docs/profil-data.md | Data Collection Engineer |
| [x] | 3 | Delta v0 berisi 11.033 baris, riwayat satu commit, dan terbaca dengan versionAsOf 0 | DESCRIBE HISTORY dan hasil cek_roundtrip (`docs/bukti/baca_keluar_delta.log`, `roundtrip_delta.md`, `verifikasi_gate_uts.log`) | Storage Engineer B |
| [x] | 4 | Parquet baseline berisi 11.033 baris dengan opsi baca yang sama dengan Delta | Hasil cek_roundtrip (`docs/bukti/roundtrip_parquet.md`, `baca_keluar_parquet.log`, `verifikasi_gate_uts.log`. Kedua `muat_raw.py` memakai `baca_csv_mentah` yang sama) | Performance Analyst |
| [x] | 5 | Redis berisi 11.033 HASH dan sorted set 9.648 anggota, glc:current bernilai 0 | Hitungan kunci dan isi glc:current (`docs/bukti/muat_redis.log`, `muat_ulang_redis.log`, `verifikasi_gate_uts.log`) | Storage Engineer A |
| [x] | 6 | Ekspor dari ketiga storage sama dengan CSV asli: jumlah baris, event_id, hash baris, 7 record multiline, dan nilai kosong | Laporan cek_roundtrip (`docs/bukti/roundtrip_delta.md`, `roundtrip_parquet.md`, `roundtrip_redis.md`, `periksa_hash_acuan.log`, `verifikasi_gate_uts.log`) | Performance Analyst |
| [x] | 7 | Muat ulang aman: dijalankan dua kali tidak mengubah hasil | Catatan uji muat ulang (`docs/bukti/muat_ulang_delta.log`, `muat_ulang_delta_hari4.log`, `muat_ulang_redis.log`) | Storage Engineer A dan B |
| [x] | 8 | Checksum CSV dan versi perangkat lunak tercatat | docs/data.md, docs/keputusan.md | Project Lead |
| [x] | 9 | Tidak ada angka kinerja resmi di folder results | Isi repositori (`docs/bukti/verifikasi_gate_uts.log`: `results/` hanya berisi `.gitkeep`) | Project Lead |

Laporan round-trip disimpan di `docs/bukti/`.

Diperiksa Project Lead pada 1 November 2026. Hasil pemeriksaan ulang tiap gate ada di `docs/bukti/verifikasi_gate_uts.log`.
Gate 1 dicentang Project Lead pada 13 November 2026 setelah README dijalankan dari clone baru `main` (komit 3b9d9a6) di komputer Project Lead, dimulai dari container, volume, dan image `spark` yang dihapus. Semua langkah LULUS (`docs/bukti/uji_gate1_clone_baru.log`), dan `python benchmark/periksa_penutupan.py --ketat` pada clone itu LULUS. Syarat "oleh anggota lain" dan tinjauan pemilik atas centang ini dicabut oleh D29. Dengan ini 9 dari 9 gate terpenuhi dan tag `uts-siap-uji` boleh diberikan.
