# Versi perangkat lunak

Dikunci Project Lead pada hari 1. Versi hanya boleh berubah lewat pull request dan catatan di `docs/keputusan.md`.

| Komponen | Versi yang dikunci | Diverifikasi? | Diverifikasi oleh dan tanggal | Bukti dan yang belum teruji |
|---|---|---|---|---|
| Hadoop (image `apache/hadoop`) | 3.3.6 | Ya | Project Lead, 29 Okt 2026 | NameNode sehat dan 1 DataNode live. CSV 8.479.717 byte ditulis ke HDFS dan dibaca kembali dengan SHA-256 sama (`docs/bukti/salin_ke_hdfs.log`). `hdfs version` mencetak Hadoop 3.3.6 (`docs/bukti/versi.log`) |
| Spark (PySpark) | 3.5.3 | Ya | Project Lead, 29 Okt 2026 | `pyspark.__version__` = 3.5.3. Job Spark membaca CSV dari HDFS: 11.033 baris, 31 kolom, 7 record multiline (`docs/bukti/uji_baca_csv.log`) |
| delta-spark | 3.2.1 | Ya | Project Lead menggantikan Storage Engineer B, 30 Okt 2026. Diulang Storage Engineer B, 30 Okt 2026 | Tabel Delta kecil ditulis ke HDFS dan dibaca kembali (3 baris), riwayat satu commit `WRITE`, commit kedua dan `versionAsOf 0` tetap 3 baris, semua berkas berreplikasi 1 (`docs/bukti/uji_delta_lingkungan.log`). Tabel uji dihapus kembali. Jar Delta dimuat lewat `spark.jars.packages` dari cache `ivy_cache`. Diulang Storage Engineer B: unduhan jar Delta dari cache kosong berhasil (3 artefak diunduh), semua berkas berreplikasi 1 (`docs/bukti/uji_delta_lingkungan_b.log`) |
| Redis (image) | 7 | Ya | Storage Engineer A, 30 Okt 2026. Diulang Project Lead di layanan Compose | Versi terpasang 7.4.12. Container sehat, `PONG`, `appendonly` = `yes`, `appendfsync` = `everysec` (`docs/bukti/versi.log`). Tulis dan baca HASH, sorted set (urutan menurun, `ZCARD`), dan STRING lulus memakai kunci `glc:smoke:*` yang dihapus kembali (`docs/bukti/smoke_redis.log`) |
| redis-py | 5.0.8 | Ya | Storage Engineer A, 30 Okt 2026. Diulang Project Lead di layanan Compose | Versi terpasang 5.0.8. Tulis dan baca HASH, sorted set, dan STRING lulus lewat `redis/smoke_test.py` (`docs/bukti/smoke_redis.log`) |
| Python di container | 3.11 | Ya | Project Lead, 29 Okt 2026 | Python 3.11.18. Menjalankan `uji_baca_csv.py` dengan benar |
| Java di container | 17 | Ya | Project Lead, 29 Okt 2026 | OpenJDK 17.0.21. Job Spark berjalan tanpa kesalahan Java |
| Streamlit | 1.67.0 | Ya untuk halaman minimal T0 | Project Lead, 20 Nov 2026 | Python 3.11, AppTest menampilkan judul tanpa pengecualian dan HTTP 200. Bukti `docs/bukti/uas/T0_lingkungan.log`. Pembacaan Redis dan halaman analitik belum diuji, menunggu T7 |
| matplotlib (host) | 3.10.1 | Ya untuk grafik v0 T5 | Project Lead, 21 Nov 2026 | Python host, menjalankan `python analitik/grafik.py --versi v0` menghasilkan 8 PNG v0 di `results/analitik/grafik/` dari CSV `results/analitik/` tanpa mengubah image `spark` |

Catatan: percobaan `docker compose up -d` pada 29 Oktober 2026 pertama gagal karena Docker Desktop belum berjalan. Setelah Docker menyala, keempat layanan naik tanpa perubahan konfigurasi.

Catatan hari 1 untuk Storage Engineer B: uji lingkungan Delta (`delta/uji_lingkungan.py`) dan `common/spark.py` ditulis dan dijalankan Project Lead pada 30 Oktober 2026 karena Storage Engineer B belum melapor. Storage Engineer B tetap pemilik berkas dan perlu menjalankan ulang serta meninjaunya. `common/spark.py` mengatur `spark.hadoop.dfs.replication=1` karena klien Spark di container tidak membaca `hdfs-site` milik NameNode dan meminta replikasi 3, padahal kontrak menyebut replikasi 1 dengan satu DataNode. Storage Engineer B sudah menjalankan ulang uji lingkungan Delta pada 30 Oktober 2026 (`docs/bukti/uji_delta_lingkungan_b.log`). Tinjauan tertulis atas kodenya belum ada.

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
