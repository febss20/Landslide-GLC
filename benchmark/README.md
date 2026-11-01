# benchmark/ (Performance Analyst)

Di UTS folder ini berisi alat bukti, bukan pengukuran kinerja.

## Yang harus kamu tulis

| Hari | Berkas | Kontrak |
|---|---|---|
| 1 | `benchmark/cek_roundtrip.py` (versi awal) | Spesifikasi lengkap di `docs/kontrak-roundtrip.md`. Kerangka awal cukup menghitung baris, `event_id`, dan hash per baris |
| 3 | `benchmark/cek_roundtrip.py` (lengkap) dan laporan | Jalankan pada ekspor Delta, Parquet, dan Redis. Simpan laporan di `docs/bukti/roundtrip_<storage>.md` |
| 3 | `tests/test_roundtrip.py` | Uji otomatis untuk pembanding, kasus minimal tercantum di `docs/kontrak-roundtrip.md` |
| 4 | `benchmark/uji_asap.py` | Lookup satu `event_id` dan 10 skor korban jiwa teratas dari tiga storage, hasilnya harus konsisten. Dijalankan dengan `docker compose exec -T spark python benchmark/uji_asap.py`, opsi `--event-id` untuk id lain dan `--log` untuk menyalin keluaran (tidak boleh ke `results/`). Bukti `docs/bukti/uji_asap.log`, uji gagal dan pembanding CSV di `docs/bukti/uji_asap_negatif.log`, uji unit `tests/test_uji_asap.py` |

## Hal yang perlu diperhatikan

- Jangan simpan angka latensi atau throughput ke `results/`. Uji asap hanya memeriksa kebenaran jawaban.
- Pembanding membaca CSV dengan pustaka standar Python, bukan Spark (keputusan D13).
- Pemeriksaan 0 (struktur berkas dan header 31 kolom asli) dijalankan lebih dulu. Ekspor yang kehilangan kolom, membawa kolom `tahun`, atau berisi baris kosong GAGAL (D21).
- Pembanding yang terlalu longgar lebih berbahaya daripada yang terlalu ketat. Kalau ragu, buat pemeriksaan gagal dan laporkan ke Project Lead.
