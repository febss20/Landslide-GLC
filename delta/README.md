# delta/ (Storage Engineer B)

Tabel Delta v0 di HDFS: data mentah masuk dalam satu commit, lalu dibaca balik dengan `versionAsOf 0`.

## Yang harus kamu tulis

| Hari | Berkas | Kontrak |
|---|---|---|
| 1 | `common/spark.py` dan `delta/uji_lingkungan.py` | Jalankan HDFS dan Spark dari konfigurasi lead (`docker/README.md`). Tulis dan baca satu tabel Delta kecil di HDFS sebagai uji, lalu isi tabel verifikasi di `docs/versi.md` |
| 2 | `delta/muat_raw.py` | CSV di HDFS jadi tabel Delta di `DELTA_V0`, partisi `tahun`, 11.033 baris, **tepat satu commit**. Pakai `common/baca_csv.py` |
| 3 | `delta/baca_keluar.py` | Baca `versionAsOf 0`, tampilkan `DESCRIBE HISTORY`, ekspor 31 kolom asli ke `exports/delta` |
| 4 | Perbaikan selisih | Perbaiki hanya jalur kodenya, jangan mengubah data. Hasil: tidak ada selisih Delta. `muat_raw.py` kini memeriksa CSV mentah sebelum menghapus tabel, dan penolakan muat tanpa `--muat-ulang` terbukti. Dilengkapi Project Lead (D20), bukti `docs/bukti/muat_ulang_delta_hari4.log` |
| 5 | Catatan Delta final | Cara muat Delta v0 dan hasil verifikasinya, ditulis di folder ini (`delta/catatan.md`). Status: final untuk UTS, bagian 8 siap disalin ke laporan. Disusun ulang Project Lead karena perbaikan di `muat_raw.py` (D20), pemilik perlu meninjau |

Ketentuan lengkap ada di `docs/kontrak-teknis.md` bagian 1 sampai 4.

## Hal yang perlu diperhatikan

- Muat ulang harus tetap menghasilkan satu commit. Kalau tabel sudah ada, hapus dulu lalu tulis ulang, bukan menimpa dengan commit kedua.
- Jangan jalankan `VACUUM`.
- Konfigurasi Docker dipegang Project Lead. Kamu yang pertama membuktikan kombinasi versi di `docs/versi.md` jalan. Kalau ada yang gagal, laporkan pesan kesalahannya ke lead, jangan mengubah `docker-compose.yml` sendiri.
- Folder ini tidak boleh punya `__init__.py` (lihat `common/README.md`).
- Pembacaan CSV yang salah (multiline, kutip, UTF-8) adalah sumber selisih paling mungkin. Periksa dulu `docs/angka-acuan.md`.
