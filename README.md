# longsor-glc-v2: Katalog Longsor NASA GLC (Delta Lake, Redis, HDFS + Parquet)

Tugas 2 Big Data, Studi Kasus 1. Kelompok 5, Kelas D. Project Lead: Alif Rasyid Febriansyah.

## Target UTS (5 hari)

Data GLC mentah **masuk** ke tiga storage lalu **keluar** lagi dengan isi yang sama persis. Tidak ada cleaning.
Cleaning, revisi R1 sampai R5, Delta v1 sampai v5, S3 dan S4, serta pengujian kinerja dikerjakan di UAS.

Dokumen acuan lengkap ada di GDocs kelompok: tab Rancangan, Pembagian Peran, dan Rencana UTS Baru (5 Hari).

## Apa isi repositori ini

Repositori ini dimulai dari kerangka yang disiapkan Project Lead: konfigurasi Docker, kontrak teknis, aturan kerja, gate, dan data masukan.
**Kode muat dan baca-keluar belum ada. Setiap peran menulisnya sendiri di folder miliknya** sesuai jadwal hari 1 sampai 5.

```
docker-compose.yml, docker/   konfigurasi lingkungan (Project Lead). Lihat docker/README.md
docs/          kontrak teknis, kontrak round-trip, angka acuan, versi, aturan kolaborasi, gate, progres harian
common/        kolom.py dan config.py (kontrak). baca_csv.py dan spark.py ditulis peran lain
data/raw/      CSV sumber (jangan diedit)
delta/         Storage Engineer B
parquet/       Performance Analyst
redis/         Storage Engineer A
benchmark/     Performance Analyst
scripts/       Data Collection Engineer
exports/       hasil ekspor CSV tiap storage (tidak ikut git)
logs/          log lokal (tidak ikut git)
results/       kosong di UTS. Angka kinerja resmi baru masuk di UAS
```

## Menyalakan lingkungan

```
docker compose up -d --build
```

Penjelasan layanan, pemeriksaan cepat, dan penanganan masalah ada di `docker/README.md`.

## Mulai dari mana

| Kamu | Baca dulu |
|---|---|
| Semua anggota | `docs/kontrak-teknis.md`, `docs/pembagian-peran.md`, `docker/README.md` |
| Data Collection Engineer | `scripts/README.md`, `docs/angka-acuan.md` |
| Storage Engineer A (Redis) | `redis/README.md` |
| Storage Engineer B (Delta) | `delta/README.md` |
| Performance Analyst | `parquet/README.md`, `benchmark/README.md`, `docs/kontrak-roundtrip.md` |

Rencana harian dan checklist ada di `docs/progres/hari-1.md` sampai `hari-5.md`. Syarat lulus UTS ada di `docs/gate-uts.md`.

## Aturan yang tidak boleh dilanggar

1. Isi sel CSV tidak boleh berubah di titik mana pun. Semua 31 kolom disimpan sebagai teks.
2. Semua skrip baca CSV memakai `common/baca_csv.py`.
3. Tidak ada angka kinerja resmi di `results/` pada UTS.
4. `VACUUM` tidak dijalankan pada tabel Delta.
5. Setiap orang commit hanya di folder miliknya. Perubahan di folder orang lain lewat pull request.
6. Kalau ada selisih pada uji baca balik, catat di `docs/keputusan.md`. Jangan diperbaiki dengan membersihkan data.
