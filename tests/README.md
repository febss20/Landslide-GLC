# tests/

Uji otomatis tanpa Spark dan tanpa Docker, dijalankan dengan `python -m unittest discover -s tests -v`.

| Berkas | Isi |
|---|---|
| `test_roundtrip.py` | Uji pembanding `benchmark/cek_roundtrip.py`: delapan kasus kontrak (identik, nilai berubah, baris hilang, kosong menjadi teks, sel multiline berubah, urutan kolom berbeda, folder `part-*.csv`, header salah), kasus tambahan (kolom `tahun` bocor, id ganda, baris kosong, jumlah kolom salah, spasi bukan kosong, jumlah multiline, header antar-part, galat masukan, kode keluar CLI), dan lima uji pada CSV asli |
| `test_hash_acuan.py` | Uji pemeriksa hash acuan milik Data Collection Engineer: identik, nilai berubah, baris hilang atau ganda, kolom hilang, kolom `tahun` bocor, baris kosong, jumlah kolom salah, dan urutan kolom berbeda yang tetap lulus |
| `test_redis_ekspor.py` | Uji fungsi murni `redis/ekspor.py`: field kosong diisi string kosong, field di luar 31 kolom ditolak, urutan numerik, dan CSV yang ditulis terbaca balik sama (multiline, kutip, UTF-8, akhir baris LF). Tanpa server Redis |
| `test_redis_loader.py` | Uji aturan pemetaan `redis/loader.py` (kolom kosong, spasi, `tahun`, skor, id ganda atau kosong, hitungan pada CSV asli). Tanpa Spark dan tanpa server Redis |
| `test_telusur_ekspor.py` | Uji `scripts/telusur_ekspor.py`: identik, hanya urutan record (termasuk sel multiline), nilai sel berubah, kutip berbeda, akhir baris CRLF, record hilang, dan dua uji pada CSV asli |
| `test_uji_asap.py` | Uji fungsi murni `benchmark/uji_asap.py` milik Performance Analyst: normalisasi (NULL jadi kosong, spasi tetap), perbandingan lookup (kolom beda disebut, spasi beda dari kosong, tidak ditemukan gagal), perbandingan top 10 (skor beda, id di atas batas beda, seri di batas, jumlah kurang), dan penolakan log di `results/`. Tanpa Spark dan tanpa Redis |
| `test_periksa_penutupan.py` | Uji `benchmark/periksa_penutupan.py` pada folder sementara: pohon lengkap lulus, berkas di `results/` (termasuk subfolder), laporan GAGAL atau hilang atau tanpa kesimpulan, kesimpulan LULUS dengan tabel berisi GAGAL, pemeriksaan kurang atau ganda, laporan storage lain, sumber bukan CSV asli, log uji asap bermasalah, opsi baca yang berbeda, kesegaran bukti (memakai repositori git sementara dengan tanggal komit yang diatur), dan menjalankan ulang storage (perintah docker diganti tiruan, termasuk folder lama yang tidak boleh dihapus). Dua uji terakhir memakai bukti asli |
| `test_tulis_csv_ekspor.py` | Uji `common.baca_csv.tulis_csv_ekspor` (D26): kolom asli hilang membatalkan ekspor dan tidak menulis apa pun, kolom `tahun` tidak ikut diekspor, urutan kolom asli. Butuh pyspark dan Java, jadi dijalankan di container: `docker compose exec -T spark python -m unittest tests.test_tulis_csv_ekspor`. Dilewati kalau pyspark tidak terpasang |
| `test_uji_negatif.py` | Uji `benchmark/uji_negatif.py` pada CSV asli: delapan kerusakan dihasilkan dan berbeda dari aslinya, data masukan tidak diubah, alat LULUS pada ekspor yang benar, dan berkode keluar 1 ("LOLOS, SALAH") kalau pembandingnya dibuat terlalu longgar |

Berkas dan laporan uji ditulis ke folder sementara. Uji tidak menulis ke `docs/bukti/`.
Uji pada CSV asli dilewati kalau `data/raw/Global_Landslide_Catalog_Export_rows.csv` tidak ada.
Kasus minimal ada di `docs/kontrak-roundtrip.md`.
