# Pembagian peran dan kepemilikan

Rincian lengkap peran ada di tab Pembagian Peran pada GDocs. Dokumen ini memetakan peran ke folder dan berkas.
Nama anggota diambil dari akun GitHub dan riwayat commit. Pemilik boleh menggantinya dengan nama lengkap.

| Peran | Nama | Folder dan berkas milik | Berkas yang harus ditulis (UTS) |
|---|---|---|---|
| Project Lead dan QA | Alif Rasyid Febriansyah | `docs/`, `.github/`, `docker-compose.yml`, `docker/`, `.dockerignore`, `common/kolom.py`, `common/config.py`, `requirements.txt`, `.gitignore`, `.gitattributes` | Konfigurasi Docker Compose dan kontrak. Tidak menulis kode peran lain, kecuali pengecualian yang dicatat di `keputusan.md` (D19 dan D20). Meninjau pull request dan mengisi gate |
| Data Collection Engineer | Gussairi | `scripts/`, `common/baca_csv.py`, `data/`, `docs/profil-data.md`, `docs/data.md` | `scripts/profil_csv.py`, `common/baca_csv.py`, `scripts/salin_ke_hdfs.sh` (atau setara), skrip hash acuan |
| Storage Engineer A (Redis) | alvinrahman79 | `redis/` | `redis/smoke_test.py`, `redis/loader.py`, `redis/ekspor.py`, `redis/kunci.md` |
| Storage Engineer B (Delta) | dhimas-ananda | `delta/`, `common/spark.py` | `delta/muat_raw.py`, `delta/baca_keluar.py`, `common/spark.py` |
| Performance Analyst | Helmi Shidqi | `parquet/`, `benchmark/` | `parquet/muat_raw.py`, `parquet/baca_keluar.py`, `benchmark/cek_roundtrip.py`, `benchmark/uji_asap.py` |

## Konfigurasi Docker

Project Lead menulis dan memegang `docker-compose.yml`, `docker/`, dan `requirements.txt`, karena berkas ini dipakai semua peran
dan Rencana UTS hari 1 menugaskan lead mengunci versi image Docker, Spark, dan delta-spark.
Storage Engineer A dan B **menjalankan dan menguji** layanan miliknya di hari 1 (Redis, serta HDFS dan Spark) lalu melapor.
Kalau butuh perubahan konfigurasi, ajukan pull request atau minta lewat grup, lead yang meninjau dan menggabungkan.
Hasil verifikasi diisi di `docs/versi.md`.

## Peran Project Lead

Yang dikerjakan lead:

- Menjaga kontrak teknis dan kontrak round-trip tetap benar dan terbaru.
- Menulis dan memelihara konfigurasi Docker Compose (`docker-compose.yml`, `docker/`).
- Mengunci versi perangkat lunak dan mencatat hasil verifikasinya.
- Meninjau setiap pull request sebelum digabung ke `main`.
- Memantau jadwal, mengisi laporan akhir hari, dan mencatat selisih di `docs/keputusan.md`.
- Mengisi gate UTS pada hari 5.

Yang tidak dikerjakan lead: menulis kode muat, baca-keluar, loader, ekspor, atau pembanding. Kalau sebuah peran
terhambat, lead membantu lewat review atau pairing, dan perubahan tetap di-commit oleh pemilik peran.

## Cadangan peran

Kalau seorang anggota berhalangan lebih dari satu hari, pemindahan tugas mengikuti tab Pembagian Peran di GDocs.
Pemindahan dicatat di `docs/keputusan.md` agar riwayat commit tetap bisa dijelaskan.
