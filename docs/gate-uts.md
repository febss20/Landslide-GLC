# Syarat lulus UTS (gate)

Diperiksa Project Lead pada hari 5. Centang hanya kalau bukti ada di repositori.

| Lulus | No | Syarat | Bukti | Diperiksa oleh |
|---|---|---|---|---|
| [ ] | 1 | Repositori dapat dijalankan dari nol oleh anggota lain | Catatan uji ulang dan README | Project Lead |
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
Gate 1 belum dicentang karena belum dijalankan anggota lain dari clone baru. Sampai gate itu terpenuhi, syarat selesai hari 5 (seluruh gate) belum terpenuhi dan tag `uts-siap-uji` belum boleh diberikan.
Pemilik gate 4 dan 6 (Performance Analyst), 3 dan 7 (Storage Engineer B), serta 5 dan 7 (Storage Engineer A) belum meninjau centang ini.
