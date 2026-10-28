# scripts/ (Data Collection Engineer)

Penjaga data masukan: profil, checksum, hash acuan, dan penyalinan ke HDFS.

## Yang harus kamu tulis

| Hari | Berkas | Kontrak |
|---|---|---|
| 1 | `scripts/profil_csv.py` | Hitung profil CSV dan tulis `docs/profil-data.md`. Semua angka di `docs/angka-acuan.md` harus terbukti. Kalau ada yang berbeda, lapor ke Project Lead sebelum lanjut |
| 1 | Daftar `event_id` dari 7 record multiline | Masuk ke `docs/profil-data.md` |
| 2 | Salin CSV ke `/glc/raw/` di HDFS dan catat SHA-256 | Salinan harus sama dengan checksum di `docs/keputusan.md`. Catat di `docs/data.md` |
| 2 | `common/baca_csv.py` | Memenuhi `docs/kontrak-teknis.md` bagian 3. Dipakai Storage Engineer B dan Performance Analyst |
| 3 | Hash per baris dari CSV sumber | Sebagai acuan perbandingan. Periksa juga 7 record multiline pada hasil ekspor |
| 4 | `scripts/data/generate.py` (opsional) | S2 sepuluh kali lipat dengan `event_id` tetap unik. Tanpa angka acak, atau catat seed di `docs/data.md` |
| 5 | `docs/data.md` final | Sumber, tanggal unduh, checksum, dan cara membuat S2 |

## Hal yang perlu diperhatikan

- Jangan mengedit `data/raw/Global_Landslide_Catalog_Export_rows.csv`. Perubahan satu byte berarti checksum dan seluruh bukti harus diulang.
- `docs/data.md` harus memuat tautan sumber dataset dan tanggal unduh. Data masukan dari lead belum menyebut keduanya.
