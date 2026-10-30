# Catatan tinjauan untuk Data Collection Engineer

Tanggal: 29 Oktober 2026. Penulis: Project Lead dan QA. Dasar: keputusan D16, D17, dan D18 di `keputusan.md`.

Status: enam perubahan di bawah sudah dikerjakan langsung oleh Project Lead (D19). DCE meninjau hasilnya dan tetap pemilik berkas.
Bukti: SHA-256 S2 baru `fb0f1c58...702a0` (dua kali dijalankan, sama), 4 uji `tests/test_hash_acuan.py` lulus, `hash_baris_s1.csv` tidak berubah.

## Hasil tinjauan

Pekerjaan sudah benar secara teknis. Angka profil, `hash_baris_s1.csv`, dan checksum S2 saya hitung ulang dan cocok.
`baca_csv.py` cocok dengan kontrak bagian 3 dan `generate.py` menghasilkan SHA-256 yang sama saat dijalankan ulang.
Yang perlu disesuaikan hanya karena kontrak berubah setelah pekerjaan dimulai: S2 dipindah ke UAS (D16) dan rumus `event_id` mengikuti Rancangan.

## Yang perlu diubah

| No | Berkas | Perubahan | Alasan |
|---|---|---|---|
| 1 | `scripts/data/generate.py` | Ganti rumus menjadi `event_id asli + k x 1.000.000`. Baris asli tetap k = 0. | Mengikuti Rancangan. Asal dibaca dengan `% 1.000.000`, nomor salinan dengan `// 1.000.000`. |
| 2 | `scripts/data/generate.py` | Tulis CSV dengan `csv.writer(..., lineterminator="\n")`. | S1 memakai LF. S2 sekarang berakhir CRLF (110.331 baris). |
| 3 | `scripts/data/generate.py` | Longitude salinan harus tetap di antara -180 dan 180. Pilih pembungkusan atau pemotongan lalu catat pilihannya. | Pada S2 ada 10 salinan dengan longitude di luar batas. |
| 4 | `scripts/data/generate.py` | Hitung `target_korban` dari CSV sumber, jangan angka tetap 31061. | Supaya galat tidak menyesatkan bila sumber berubah. |
| 5 | `docs/data.md` | Pindahkan bagian 4 dan paragraf S2 di bagian 5 ke catatan "Prototipe UAS". Hapus seed S2 dari Gate 8. Jangan menulis status LULUS untuk gate. | S2 di luar lingkup UTS (D16). Status gate diputuskan Project Lead setelah ada bukti. |
| 6 | `scripts/hash_acuan.py` | Mode `periksa` harus menghitung baris ganda dan GAGAL bila ada. Tambahkan satu uji untuk kasus ini. | Ekspor dengan satu baris ganda sekarang lolos dengan kode keluar 0. Kontrak round-trip meminta pemeriksaan tanpa ganda. |

Setelah perubahan 1 sampai 4, jalankan ulang generator dan catat checksum baru di `docs/data.md` dalam bagian prototipe UAS.

## Yang tidak perlu diubah

- Pembacaan CSV, profil data, `hash_baris_s1.csv`, dan `salin_ke_hdfs.py`.
- Kode `generate.py` tetap disimpan sebagai prototipe UAS, tidak dihapus.

## Bukti yang masih kurang

Bagian ini diselesaikan Project Lead, bukan DCE:

- Log `uji_baca_csv.py` dan `salin_ke_hdfs.py` di Docker, disimpan di `docs/bukti/`.
- Status Gate 2 dan Gate 8 baru diisi setelah log ada.

## Dikerjakan di UAS

- Kolom `is_synthetic` dan `source_event_id`.
- Skema 33 kolom di `baca_csv.py`, dikoordinasikan dengan peran lain.
- Pemuatan S2 sampai S4 ke tiga storage.
