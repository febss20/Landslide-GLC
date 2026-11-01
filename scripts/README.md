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
| 4 | `scripts/telusur_ekspor.py`, `docs/data.md` | Jelaskan mengapa SHA-256 berkas ekspor berbeda dari CSV sumber (hanya urutan record, bukan isi), dan lengkapi `docs/data.md`. Catatan penelusuran ada di `docs/keputusan.md`, bukti `docs/bukti/telusur_ekspor.log`. Dikerjakan Project Lead karena Data Collection Engineer belum melapor (D20) |
| 5 | `docs/data.md` final | Sumber, tanggal unduh, dan checksum (termasuk salinan di HDFS) |

## Catatan untuk UAS: S2 ditunda (keputusan D16)

Tidak ada generator S2 di UTS. Yang perlu diketahui saat nanti dikerjakan:

- Rumus `event_id asli x 1.000 + k` dari Rancangan menghasilkan `event_id` ganda dengan baris asli (97 di S2, 1.081 di S4).
- Rumus pengganti yang sudah dipakai di Rancangan: `event_id asli + k x 1.000.000` dengan k = 0 untuk baris asli. Asal baris = `event_id % 1.000.000`, nomor salinan = `event_id // 1.000.000`.
- `is_synthetic` dan `source_event_id` baru ditambahkan di UAS, dan `common/baca_csv.py` perlu skema 33 kolom tersendiri saat itu.

## Hal yang perlu diperhatikan

- Jangan mengedit `data/raw/Global_Landslide_Catalog_Export_rows.csv`. Perubahan satu byte berarti checksum dan seluruh bukti harus diulang.
- `docs/data.md` harus memuat tautan sumber dataset dan tanggal unduh. Data masukan dari lead belum menyebut keduanya.
