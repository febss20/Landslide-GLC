# parquet/ (Performance Analyst)

Baseline HDFS + Parquet: dasar pembanding untuk Delta Lake di UAS. Di UTS cukup membuktikan data masuk dan keluar sama.

## Yang harus kamu tulis

| Hari | Berkas | Kontrak |
|---|---|---|
| 2 | `parquet/muat_raw.py` | CSV di HDFS jadi Parquet di `PARQUET_RAW`, kompresi Snappy, partisi `tahun`, 11.033 baris. Opsi baca **identik** dengan Delta karena memakai `common/baca_csv.py`. Ada opsi muat ulang |
| 3 | `parquet/baca_keluar.py` | Baca Parquet dan ekspor 31 kolom asli ke `exports/parquet` |

Pembanding dan uji asap ada di `benchmark/README.md`.

## Hal yang perlu diperhatikan

- Parquet dan Delta harus dimuat dari opsi baca yang sama. Kalau berbeda, perbandingan di UAS menjadi tidak adil.
- Dokumentasi baseline (alasan memilih Snappy dan partisi tahun, serta cara muat ulang) ditulis di folder ini pada hari 5.
- Tab Pembagian Peran di GDocs masih menaruh Parquet di Storage Engineer B. Keputusan D8 di `docs/keputusan.md` memakai Performance Analyst.
