# Versi perangkat lunak

Dikunci Project Lead pada hari 1. Versi hanya boleh berubah lewat pull request dan catatan di `docs/keputusan.md`.

| Komponen | Versi yang dikunci | Diverifikasi? | Diverifikasi oleh dan tanggal | Bukti dan yang belum teruji |
|---|---|---|---|---|
| Hadoop (image `apache/hadoop`) | 3.3.6 | Sebagian | Project Lead, 28 Okt 2026 | NameNode sehat dan 1 DataNode live di `dfsadmin -report`. Tulis dan baca file di HDFS belum diuji |
| Spark (PySpark) | 3.5.3 | Sebagian | Project Lead, 28 Okt 2026 | `pyspark.__version__` = 3.5.3 di container. Job Spark belum dijalankan |
| delta-spark | 3.2.1 | Belum | | Paket bisa diimpor, tetapi tulis dan baca tabel Delta di HDFS belum diuji (termasuk unduhan jar) |
| Redis (image) | 7 | Sebagian | Project Lead, 28 Okt 2026 | Container sehat, `PONG`, `appendfsync` = `everysec`. Nilai `appendonly` belum dicek |
| redis-py | 5.0.8 | Sebagian | Project Lead, 28 Okt 2026 | Paket bisa diimpor. Tulis dan baca HASH dan sorted set belum diuji |
| Python di container | 3.11 | Belum | | Versi belum dicetak |
| Java di container | 17 | Belum | | Versi belum dicetak. Tidak ada kesalahan Java saat impor PySpark |

Hasil `docker compose up -d` pertama (28 Oktober 2026): keempat layanan menyala, `redis` dan `namenode` berstatus healthy,
dan `hadoop.env` terbukti terbaca karena DataNode berhasil mendaftar ke NameNode.

Dasar pemilihan:

- delta-spark seri 3.2.x ditujukan untuk Spark 3.5.x. Cek ulang pada tabel kompatibilitas di dokumentasi Delta Lake
  sebelum menurunkan atau menaikkan salah satunya.
- Redis memakai persistensi AOF dengan `appendfsync everysec`, kebijakan bawaan Redis.

Isi kolom "Diverifikasi?" dengan "Ya" hanya setelah komponen itu lulus uji tulis dan baca yang sebenarnya, bukan sekadar menyala atau terimpor. "Sebagian" berarti baru menyala atau terimpor.
Kalau kombinasi versi gagal, catat pesan kesalahannya di `docs/keputusan.md` sebelum mengganti.

Konfigurasi ada di `docker-compose.yml` dan `docker/` (dipegang Project Lead). `requirements.txt` di akar repo memuat versi paket Python yang sama dan dipakai Dockerfile `spark`.

Urutan verifikasi hari 1:

1. Project Lead menjalankan `docker compose up -d --build` dan mengisi baris Hadoop, Spark, Python, dan Java.
2. Storage Engineer A menjalankan `redis/smoke_test.py` dan mengisi baris Redis dan redis-py.
3. Storage Engineer B menulis dan membaca satu tabel Delta kecil di HDFS dan mengisi baris delta-spark.
