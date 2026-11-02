# Pekerjaan yang dipindah ke UAS

UTS membahas bagaimana data disimpan (D27). UAS punya tiga tahap, ditambah uji ketahanan:

| Tahap UAS | Isi | Keluaran |
|---|---|---|
| Pre-processing | Cleaning (parse tanggal, konversi tipe), revisi R1 sampai R5, generator S2 sampai S4, Delta v1 sampai v5 | Tabel bersih dan Delta v1 sampai v5, `docs/hasil-revisi.md` |
| Analitik | Sederhana: tren kejadian dan korban per tahun dan kategori pada v0 dan v5 (Q4), dan ringkasan per negara (Q3) | `results/q4.csv`, `results/q1_q3.csv`, tabel atau grafik di laporan |
| Query | Q1 sampai Q6 resmi dengan p50 dan p95, konkurensi 1, 10, dan 50 klien | `results/` sesuai tab Rencana dan Progres UAS |
| Ketahanan | Uji gagal tulis dan pemulihan Redis | `results/gagal_tulis.md`, `results/pemulihan.csv` |

Tidak ada model ML dan akurasi model tidak dibahas. Yang dinilai adalah proses analitik big data di atas penyimpanan yang dipilih.
Dikerjakan setelah UTS. Tidak ada satu pun dari ini yang dikerjakan di repositori pada tahap UTS.

| Pekerjaan | Peran | Keterangan |
|---|---|---|
| Skrip cleaning: parse event_date, konversi tipe kolom | Data Collection Engineer | Hasilnya menjadi dasar Q4 yang butuh tahun dan angka. Baru dikerjakan di UAS dan tidak ada di UTS (D1, D17) |
| Skrip revisi R1 sampai R5 dan catatan baris terkena | Data Collection Engineer | R1 dan R2 memakai kondisi data nyata dan dikerjakan di UAS sebagai pre-processing (D17 dan D27). R3 sampai R5 simulasi |
| Delta v1 sampai v5 dengan MERGE dan time travel | Storage Engineer B | Dimulai dari v0 yang dibuat di UTS |
| Tulis ulang partisi di baseline Parquet untuk tiap revisi | Performance Analyst | Pembanding biaya revisi terhadap MERGE di Delta |
| Muat ulang Redis dari Delta v5 | Storage Engineer A | Termasuk Q3 yang butuh ringkasan per negara |
| Generator skenario volume dan pemuatan S2, S3, dan S4 | Data Collection Engineer dan Storage Engineer B | Rumus `event_id` salinan sudah ditetapkan di Rancangan (D16). Termasuk kolom `is_synthetic` dan `source_event_id`, dan skema 33 kolom di `baca_csv.py`. Dimuat dengan data hasil skrip cleaning UAS |
| Q1 sampai Q6 resmi, konkurensi, uji gagal tulis, uji pemulihan Redis, dan analisis H1 sampai H5 | Performance Analyst dan Storage Engineer A dan B | Sesuai matriks pengujian pada tab Rencana dan Progres UAS |
