# Kontrak round-trip

Spesifikasi pembanding yang ditulis Performance Analyst di `benchmark/cek_roundtrip.py`.
Pembanding ini adalah bukti inti UTS: data yang keluar sama dengan data yang masuk.

## Masukan

- `--sumber`: CSV asli.
- `--ekspor`: satu berkas CSV atau satu folder hasil tulis Spark (berisi `part-*.csv`).
- `--nama`: nama storage untuk laporan.
- `--laporan`: jalur berkas markdown. Laporan disimpan di `docs/bukti/roundtrip_<storage>.md`, bukan di `results/`.
- `--jumlah-diharapkan`: jumlah record sumber, diisi 11033.

## Cara membaca CSV

Pustaka standar Python (`csv`), `newline=""`, UTF-8. Pembaca ini sengaja **bukan** Spark supaya hasilnya tidak ikut
terpengaruh kesalahan opsi baca Spark. Header ekspor harus berisi tepat 31 kolom asli. Urutan kolom di berkas boleh berbeda,
hasil baca diurutkan ke urutan `KOLOM_ASLI`. Jumlah kolom tiap record harus sama dengan header.

## Pemeriksaan (semua wajib lulus)

| No | Pemeriksaan |
|---|---|
| 1 | Jumlah record sumber sama dengan angka acuan (11.033) |
| 2 | Jumlah record ekspor sama dengan sumber |
| 3 | Himpunan `event_id` sama |
| 4 | Tidak ada `event_id` ganda di kedua sisi |
| 5 | SHA-256 per record sama. Hash dihitung dari 31 nilai urut `KOLOM_ASLI` yang digabung dengan pemisah `\x1f` |
| 6 | Himpunan record dengan baris baru di dalam sel sama (7 record) dan hash-nya cocok |
| 7 | Jumlah nilai kosong per kolom sama |

Kalau ada hash yang berbeda, laporan mencantumkan contoh `event_id` beserta nama kolom yang berbeda.

## Keluaran

- Cetakan LULUS atau GAGAL per pemeriksaan dan kesimpulan akhir.
- Kode keluar 0 kalau semua lulus, 1 kalau ada yang gagal.
- Berkas markdown berisi tabel hasil.

## Aturan

- Pembanding tidak boleh melonggarkan pemeriksaan agar lulus. Kalau ada pilihan seperti mengabaikan CRLF di dalam sel,
  pilihan itu harus eksplisit lewat argumen, dan pemakaiannya wajib dicatat di `docs/keputusan.md`.
- Dalam data sumber saat ini tidak ada karakter CR, jadi selisih CRLF yang muncul di ekspor berasal dari penulis CSV dan harus dicatat sebagai temuan.
- Pembanding wajib punya uji otomatis di `tests/` (ditulis Performance Analyst) yang mencakup kasus identik, nilai berubah, baris hilang, kosong menjadi teks,
  sel multiline, urutan kolom berbeda, folder `part-*.csv`, dan header salah.
