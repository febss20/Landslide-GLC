# common/

Kode yang dipakai bersama. Pemilik tiap berkas berbeda.

| Berkas | Pemilik | Status | Isi |
|---|---|---|---|
| `kolom.py` | Project Lead | ada | 31 nama kolom asli dan angka acuan |
| `config.py` | Project Lead | ada | Nama jalur HDFS, folder ekspor, dan nama kunci Redis |
| `baca_csv.py` | Data Collection Engineer | **ditulis hari 2** | Fungsi baca CSV mentah dan penambah kolom `tahun`. Spesifikasi di `docs/kontrak-teknis.md` bagian 3 |
| `spark.py` | Storage Engineer B | **ditulis hari 1 atau 2** | Pembuat SparkSession bersama dengan Delta |

Aturan:

- `kolom.py` dan `config.py` hanya diubah lewat pull request yang ditinjau semua pemilik peran.
- Skrip muat Delta dan Parquet wajib memakai `baca_csv.py`. Dilarang menulis opsi baca CSV sendiri.
- Folder `delta/` dan `redis/` memakai nama yang sama dengan paket Python. Jangan beri `__init__.py` di dalamnya dan
  jalankan skripnya langsung (`python delta/muat_raw.py`), bukan dengan `python -m`.
