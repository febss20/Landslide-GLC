# redis/ (Storage Engineer A)

Lapisan sajian di memori. Di UTS Redis dimuat dari Delta v0 lalu dibaca balik seluruhnya.

## Yang harus kamu tulis

| Hari | Berkas | Kontrak |
|---|---|---|
| 1 | `redis/smoke_test.py` | Layanan `redis` sudah dikonfigurasi lead (AOF `everysec`). Uji tulis dan baca satu HASH dan satu sorted set, serta baca pengaturan `appendonly` dan `appendfsync`. Isi tabel verifikasi di `docs/versi.md` |
| 2 | `redis/kunci.md`, prototipe `redis/loader.py` | Dokumentasikan pemetaan kunci. Boleh memakai sumber sementara (Parquet) sebelum Delta siap. Ditulis Project Lead karena Storage Engineer A belum melapor (D20), bukti `docs/bukti/muat_redis_prototipe.log` |
| 3 | `redis/loader.py` final, `redis/ekspor.py` | Muat dari Delta `versionAsOf 0`: 11.033 HASH, 9.648 anggota sorted set, `glc:current` = 0. Ekspor semua HASH ke `exports/redis/glc_redis.csv`. Ditulis Project Lead karena Storage Engineer A belum melapor (D20), bukti `docs/bukti/muat_redis.log`, `docs/bukti/ekspor_redis.log`, dan `docs/bukti/roundtrip_redis.md` |
| 4 | Perbaikan selisih dan uji muat ulang | Muat ulang dua kali tidak mengubah hasil. Hasil: tidak ada selisih Redis, hitungan kunci tetap, kunci sisa v0 hilang, kunci di luar `glc:v0:` tidak disentuh. Ditulis Project Lead karena Storage Engineer A belum melapor (D20), bukti `docs/bukti/muat_ulang_redis.log` |
| 5 | `redis/kunci.md` final | Kunci, aturan, dan hasil verifikasi. Status: final untuk UTS, dengan bagian Redis untuk laporan di bagian akhir. Ditulis Project Lead karena Storage Engineer A belum melapor (D20), pemilik perlu meninjau |

Pemetaan kunci dan aturannya ada di `docs/kontrak-teknis.md` bagian 5.

## Hal yang perlu diperhatikan

- Nilai di HASH adalah teks persis seperti di CSV. Hanya skor sorted set yang menjadi angka.
- Field kosong tidak disimpan. Saat ekspor, field yang tidak ada diisi string kosong.
- Muat ulang: `UNLINK` semua kunci berawalan `glc:v0:` dan juga `glc:current`, tulis ulang, dan tulis `glc:current` paling akhir (D22).
- `glc:current` ditulis paling akhir dan hanya kalau verifikasi data lulus. `redis/ekspor.py` menolak berjalan tanpa penanda itu (D22).
- Folder ini tidak boleh punya `__init__.py` (lihat `common/README.md`).
- Redis hanya turunan dari satu versi Delta. Kalau datanya rusak, bangun ulang dari Delta, jangan diperbaiki langsung.
