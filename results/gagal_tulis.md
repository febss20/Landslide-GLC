# Hasil Uji Gagal Tulis (Kartu Cadangan G1)

Dijalankan pada tabel sementara `s2/g1/{delta,parquet}` berisi S2 v0 (`110.330` baris) lalu dilakukan append S2 sekali lagi dan dihentikan paksa (`pkill -9 -f gagal_tulis.py`) setelah berkas `part-` baru terdeteksi di HDFS. Folder sementara `s2/g1` dihapus sesudah pemeriksaan.

| Storage | Baris sebelum | Berkas `part-` baru sebelum kill | Job selesai sebelum kill | Baris sesudah kill | Keadaan berkas sesudah kill |
|---|---:|---:|---|---:|---|
| Delta | 110.330 | 38 | False | 110330 | `total_part=90 part_utama=90 part_temporary=0` |
| Parquet | 110.330 | 2 | False | 110330 | `total_part=21 part_utama=21 part_temporary=0` |

## Riwayat Delta dan penjelasan temuan

- Versi Delta sebelum kill: `[(0, 'WRITE')]`
- Versi Delta sesudah kill: `[(0, 'WRITE')]`
- **Delta:** Penulisan langsung membuat berkas `part-*.snappy.parquet` baru di direktori partisi sebelum commit log transaksi ditulis. Sebelum kill terdeteksi 38 berkas baru, dan sesudah kill direktori berisi 90 berkas dari 21 berkas awal. Berkas tambahan itu tidak tercatat di `_delta_log`, sehingga pembacaan tetap melihat versi `0` secara atomik dengan jumlah baris utuh (`110.330`).
- **Parquet:** Spark 3.5.3 dengan Hadoop 3.3.6 memakai `FileOutputCommitter` bawaan (algoritma v1) yang menulis berkas `part-*` sementara ke subdirektori `_temporary/` lalu memindahkannya saat commit akhir. Sebelum kill terdeteksi 2 berkas baru. Sesudah kill, partisi aktif tetap berisi 21 berkas sehingga jumlah baris yang terbaca tetap `110.330`.

Sumber bukti: `docs/bukti/uas/G1_gagal_tulis.log`.
