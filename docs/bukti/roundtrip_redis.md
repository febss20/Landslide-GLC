# Laporan round-trip: redis

- Waktu: 2026-11-01 10:40:55
- Sumber: `data/raw/Global_Landslide_Catalog_Export_rows.csv`
- Ekspor: `exports/redis/glc_redis.csv`
- Kesimpulan: **LULUS**

| No | Pemeriksaan | Hasil | Keterangan |
|---|---|---|---|
| 0 | Struktur berkas dan header 31 kolom asli | LULUS | Header tepat 31 kolom asli, setiap part sama, tidak ada baris kosong atau kolom salah |
| 1 | Jumlah record sumber sama dengan angka acuan | LULUS | Diharapkan 11033, didapat 11033 |
| 2 | Jumlah record ekspor sama dengan sumber | LULUS | Sumber 11033, ekspor 11033 |
| 3 | Himpunan event_id sama | LULUS | Himpunan identik |
| 4 | Tidak ada event_id ganda | LULUS | Tidak ada event_id ganda di kedua sisi |
| 5 | SHA-256 per record sama | LULUS | Semua hash identik |
| 6 | Record dengan baris baru di dalam sel sama | LULUS | Sumber 7 record (diharapkan 7), ekspor 7, himpunan sama, hash cocok |
| 7 | Jumlah nilai kosong per kolom sama | LULUS | Jumlah nilai kosong per kolom identik |
