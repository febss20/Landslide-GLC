# Ringkasan progres UTS

Kelompok 5 Kelas D, Tugas 2 Big Data, Studi Kasus 1 (NASA Global Landslide Catalog). Status per 1 November 2026. Ditulis Project Lead.

## Target dan hasil

Data GLC mentah (11.033 record, 31 kolom, 7 record dengan baris baru di dalam sel) **masuk** ke tiga storage lalu **keluar** lagi dengan isi sama persis, tanpa cleaning.

| Storage | Isi setelah dimuat | Round-trip dan hash acuan | Muat ulang |
|---|---|---|---|
| Delta Lake di HDFS | Tabel v0 dalam satu commit, 21 partisi `tahun`, 11.033 baris | LULUS, 11.033 cocok, 7 dari 7 multiline utuh | Dua kali, tetap v0 |
| Parquet di HDFS | Baseline Snappy, 21 partisi `tahun`, 11.033 baris | LULUS, 11.033 cocok, 7 dari 7 multiline utuh | Dua kali `--muat-ulang`, tetap 11.033 baris (`docs/bukti/muat_parquet.log`) |
| Redis 7.4.12 | 11.033 HASH, sorted set 9.648 anggota, `glc:current` = 0 | LULUS, 11.033 cocok, 7 dari 7 multiline utuh | Dua kali, tetap 11.035 kunci |

Uji asap baca (lookup `event_id` dan 10 korban jiwa teratas) memberi jawaban sama di tiga storage dan sama dengan hitungan langsung dari CSV. Tidak ada angka kinerja yang dicatat, dan `results/` hanya berisi `.gitkeep`.

## Gate

9 dari 9 gate terpenuhi dan bukti ada di repositori (`docs/gate-uts.md`, `docs/bukti/verifikasi_gate_uts.log`). Gate 1 dipenuhi pada 13 November 2026 dengan menjalankan README dari clone baru `main` di komputer Project Lead, dimulai dari volume dan image `spark` yang dihapus (`docs/bukti/uji_gate1_clone_baru.log`). Syarat "oleh anggota lain" dicabut oleh D29.

## Kerja per hari

| Hari | Hasil |
|---|---|
| 1 | Lingkungan Docker (HDFS, Spark, Redis), versi dikunci dan diverifikasi, profil data, kontrak teknis dan pembanding round-trip |
| 2 | CSV di HDFS, muat Delta v0 dan Parquet, prototipe Redis |
| 3 | Pemuat Redis final dari Delta v0, ekspor ketiga storage, round-trip dan hash acuan lulus |
| 4 | Muat ulang aman, penelusuran selisih byte, README dari nol, uji asap baca |
| 5 | Dokumen final, pemeriksaan gate, ringkasan ini |

## Temuan penting

1. Isi HDFS hilang sesudah `docker compose stop` lalu `start`, karena NameNode memformat ulang direktorinya. Petunjuk yang salah dikoreksi dan pemulihannya didokumentasikan.
2. `delta/muat_raw.py --muat-ulang` menghapus tabel sebelum memeriksa CSV mentah. Terbukti menghapus tabel lalu gagal, dan diperbaiki.
3. Klien Spark meminta replikasi HDFS 3 padahal hanya ada satu DataNode: 21 dari 22 blok under-replicated, 0 setelah `spark.hadoop.dfs.replication=1` (D25). `tulis_csv_ekspor` membuang kolom asli yang hilang diam-diam, dan kini membatalkan ekspor (D26).
4. Alat hash acuan awal meloloskan ekspor tanpa kolom `event_time`, dengan kolom `tahun`, atau dengan baris kosong. Alat diperketat dan diuji gagal.
5. SHA-256 berkas ekspor berbeda dari CSV sumber hanya karena urutan record. Byte dan baris fisiknya sama. Catatan awal yang menyebut penulisan kutip berbeda salah dan dikoreksi.

## Keputusan utama

UTS hanya membahas penyimpanan, sedangkan pre-processing, analitik, dan query di UAS (D1, D27). Tanpa cleaning dan semua kolom bertipe teks (D1, D2). `tahun` hanya untuk partisi (D3). Kosong adalah NULL di Delta dan Parquet, tidak disimpan di HASH Redis (D4). S2 ditunda ke UAS (D16). HDFS tanpa volume (D15). `glc:current` ditulis paling akhir (D22). Di branch `docs/keputusan-ulang` Project Lead boleh menulis berkas peran lain (D20). Daftar lengkap di `docs/keputusan.md`.

## Batas dan yang belum selesai

- **Tag.** Seluruh gate terpenuhi (D29). Tag `uts-siap-uji` harus menunjuk komit akhir di `main`. Sesudah perubahan 13 November 2026 digabung, jalankan `git checkout main`, `git pull`, dan `python benchmark/periksa_penutupan.py --ketat` (harus LULUS tanpa peringatan), lalu `git tag -a uts-siap-uji -m "UTS siap uji"` dan `git push origin uts-siap-uji`.
- **Pekerjaan peran lain ditulis Project Lead (D20). Tinjauan pemilik tidak lagi menjadi syarat penutupan (D29).** Storage Engineer A tidak melapor: `redis/loader.py`, `redis/ekspor.py`, `redis/kunci.md`. Data Collection Engineer tidak melapor hari 4 dan 5: perbaikan `scripts/hash_acuan.py`, `scripts/telusur_ekspor.py`, `docs/data.md`. Perbaikan di `delta/muat_raw.py`, `parquet/baca_keluar.py`, `parquet/README.md`, dan `benchmark/periksa_penutupan.py` juga belum dibaca pemiliknya.
- **Performance Analyst.** Dokumentasi baseline Parquet dan `benchmark/` masuk (komit `4d30581`) lalu diperbaiki Project Lead: petunjuk HDFS yang salah, pemeriksa penutupan yang terlalu longgar, dan klaim `multiLine` yang belum diuji. PA perlu membaca perubahan itu.
- **Terbukti hanya di satu komputer** (Windows 11, Docker Desktop), dan ini diterima (D29). Unduhan jar Delta dan build ulang image `spark` sudah teruji pada gate 1. Unduhan image dasar dan komputer dengan sistem operasi lain belum teruji.
- **Belum terbukti:** muat ulang yang terputus di tengah penulisan, ketahanan Redis saat komputer mati, dan aturan seri pada top 10 di data nyata (data tidak punya seri di batas).
- **Administrasi.** Nomor D20 sampai D23 di branch ini berbeda dari `plan/reserve`, dan aturan penamaan branch belum ditetapkan di `docs/keputusan.md`.
