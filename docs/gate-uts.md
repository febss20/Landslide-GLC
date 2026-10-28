# Syarat lulus UTS (gate)

Diperiksa Project Lead pada hari 5. Centang hanya kalau bukti ada di repositori.

| Lulus | No | Syarat | Bukti | Diperiksa oleh |
|---|---|---|---|---|
| [ ] | 1 | Repositori dapat dijalankan dari nol oleh anggota lain | Catatan uji ulang dan README | Project Lead |
| [ ] | 2 | Profil data sesuai Rancangan: 11.033 record, 31 kolom, 7 record multiline | docs/profil-data.md | Data Collection Engineer |
| [ ] | 3 | Delta v0 berisi 11.033 baris, riwayat satu commit, dan terbaca dengan versionAsOf 0 | DESCRIBE HISTORY dan hasil cek_roundtrip | Storage Engineer B |
| [ ] | 4 | Parquet baseline berisi 11.033 baris dengan opsi baca yang sama dengan Delta | Hasil cek_roundtrip | Performance Analyst |
| [ ] | 5 | Redis berisi 11.033 HASH dan sorted set 9.648 anggota, glc:current bernilai 0 | Hitungan kunci dan isi glc:current | Storage Engineer A |
| [ ] | 6 | Ekspor dari ketiga storage sama dengan CSV asli: jumlah baris, event_id, hash baris, 7 record multiline, dan nilai kosong | Laporan cek_roundtrip | Performance Analyst |
| [ ] | 7 | Muat ulang aman: dijalankan dua kali tidak mengubah hasil | Catatan uji muat ulang | Storage Engineer A dan B |
| [ ] | 8 | Checksum CSV, versi perangkat lunak, dan seed (bila S2 dibuat) tercatat | docs/data.md, docs/keputusan.md | Project Lead |
| [ ] | 9 | Tidak ada angka kinerja resmi di folder results | Isi repositori | Project Lead |

Laporan round-trip disimpan di `docs/bukti/`.
