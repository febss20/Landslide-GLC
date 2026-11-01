# Kunci Redis (UTS)

Redis di UTS adalah lapisan sajian di memori. Isinya turunan Delta versionAsOf 0 dan dibaca balik seluruhnya.
Pemetaan mengikuti `docs/kontrak-teknis.md` bagian 5 dan keputusan D4 sampai D7, D22, dan D23. Nama kunci berasal dari `common/config.py`.
Nama kunci di sini berlaku di UTS dan berbeda dari Tabel 9 di Rancangan, yang berlaku di UAS (D23).

Status dokumen: final untuk UTS (1 November 2026). Ditulis Project Lead karena Storage Engineer A belum melapor (D20). Pemilik perlu meninjau.

## Kunci

| Kunci | Tipe | Isi | Jumlah |
|---|---|---|---|
| `glc:v0:event:{event_id}` | HASH | Semua kolom asli yang tidak kosong. Nilai berupa teks persis seperti di CSV | 11.033 |
| `glc:v0:z:fatality` | Sorted set | Anggota `event_id`, skor `fatality_count` sebagai angka | 9.648 |
| `glc:current` | STRING | Nomor versi Delta yang aktif, bernilai `0`. Ditulis paling akhir, hanya kalau verifikasi data lulus | 1 |

Jumlah kunci di database setelah muat: 11.035 (11.033 HASH, 1 sorted set, 1 penanda versi).

Contoh isi (nilai nyata dari data, dibaca dengan `redis-cli`):

| Perintah | Hasil |
|---|---|
| `GET glc:current` | `0` |
| `HLEN glc:v0:event:955` | 27 (31 kolom dikurangi `event_time`, `storm_name`, `photo_link`, dan `notes` yang kosong) |
| `HEXISTS glc:v0:event:955 event_time` | 0 (kolom kosong tidak disimpan) |
| `HEXISTS glc:v0:event:955 tahun` | 0 (kolom partisi bukan bagian dari HASH) |
| `ZREVRANGE glc:v0:z:fatality 0 2 WITHSCORES` | `4924` skor 5000, `6009` skor 2100, `2218` skor 1765 |
| `EXISTS glc:v0:event:236` dan `ZSCORE glc:v0:z:fatality 236` | 1 dan kosong. Event 236 tidak punya `fatality_count`, jadi ada HASH tetapi bukan anggota sorted set |

## Aturan

- Kolom kosong atau NULL tidak disimpan di HASH. Saat ekspor, field yang tidak ada diisi string kosong (D4).
  Kosong berarti NULL atau string kosong. Nilai berisi spasi saja dan nilai `0` bukan kosong, jadi disimpan.
- Isi sel tidak diubah: tidak ada trim, tidak ada penyeragaman huruf, tidak ada pengubahan format. Teks multiline dan non-ASCII disimpan apa adanya.
- Kolom `tahun` tidak masuk HASH. Itu kolom partisi dan bukan bagian dari 31 kolom asli (D3). Ekspor menolak field di luar 31 kolom asli.
- Sorted set hanya berisi baris yang `fatality_count`-nya terisi. 11.033 dikurangi 1.385 kosong sama dengan 9.648 (D6).
  Skor `0` tetap anggota.
- Skor sorted set berupa angka (D7). Nilai `fatality_count` di HASH tetap teks. Pemuat berhenti dengan pesan galat yang menyebut `event_id` kalau ada nilai yang tidak bisa menjadi bilangan terhingga.
- Semua 31 kolom masuk HASH agar ekspor bisa dibandingkan baris demi baris. Pemetaan ringkas ditentukan ulang di UAS (D5).
- `event_id` yang kosong atau ganda di sumber membuat pemuat berhenti. Dua baris dengan id sama tidak boleh saling menimpa tanpa terlihat.
- Muat ulang aman: pemuat menghapus dengan `UNLINK` semua kunci berawalan `glc:v0:` dan juga `glc:current`, lalu menulis ulang (D22).
  Kunci di luar awalan itu, seperti `glc:smoke:*` milik `smoke_test.py`, tidak disentuh.
- `glc:current` ditulis paling akhir, setelah verifikasi data lulus. Kalau muat gagal di tengah jalan atau verifikasi gagal, penanda tidak ada, sehingga data setengah jadi tidak terlihat seperti versi yang aktif (D22).
- `redis/ekspor.py` menolak berjalan kalau `glc:current` tidak bernilai `0`.
- Redis hanya turunan Delta. Kalau datanya rusak, bangun ulang dengan menjalankan `redis/loader.py`. Jangan perbaiki langsung di Redis.

## Muat dan baca balik

```
docker compose exec -T spark python redis/loader.py
docker compose exec -T spark python redis/ekspor.py
docker compose exec -T spark python benchmark/cek_roundtrip.py --sumber data/raw/Global_Landslide_Catalog_Export_rows.csv --ekspor exports/redis/glc_redis.csv --nama redis
```

Jalankan dari akar repositori dan jangan dengan `python -m` (D11). Prasyarat: tabel Delta v0 sudah ada di HDFS (`python delta/muat_raw.py`).
Kalau belum ada, pemuat berhenti dengan kode 1 dan tidak menyentuh Redis.

`redis/loader.py`:

1. Membaca 31 kolom asli dari Delta `versionAsOf 0` dengan Spark (kolom `tahun` tidak ikut).
2. Menyiapkan HASH dan anggota sorted set di memori, dan berhenti kalau ada `event_id` kosong, `event_id` ganda, atau skor yang bukan angka.
3. `UNLINK` semua kunci `glc:v0:*` dan `glc:current`.
4. Menulis HASH lewat pipeline per 500 baris, lalu sorted set per 500 anggota.
5. Membaca balik Redis dan membandingkannya dengan baris sumber (enam pemeriksaan data). Kalau ada yang gagal, berhenti dengan kode 1 tanpa menulis `glc:current`.
6. Menulis `glc:current` = 0 paling akhir dan memeriksanya.

`redis/ekspor.py` membaca semua HASH `glc:v0:event:*`, mengisi field yang tidak ada dengan string kosong, dan menulis `exports/redis/glc_redis.csv`
(31 kolom asli, urut `event_id`) dengan pustaka `csv`, UTF-8, `newline=""`, dan akhir baris LF.

## Hasil verifikasi

| Pemeriksaan | Hasil | Bukti |
|---|---|---|
| Muat dari Delta `versionAsOf 0`, tiga kali berturut-turut | Tiga kali LULUS. Jumlah akhir tetap: 11.033 HASH, 9.648 anggota, `glc:current` = 0, 11.035 kunci | `docs/bukti/muat_redis.log` bagian 2 dan 3 |
| Uji muat ulang hari 4: dua kali muat dari Delta yang baru dimuat ulang | Dua kali LULUS dan hitungan tetap: 11.033 HASH, 9.648 anggota, 11.035 kunci. HASH dan anggota sorted set palsu (`event_id` 99999999) hilang, kunci `glc:smoke:uji_h4` di luar awalan `glc:v0:` tetap ada. Ekspor, round-trip, dan hash acuan sesudahnya LULUS | `docs/bukti/muat_ulang_redis.log` bagian 1 sampai 4 |
| Delta tidak ada saat muat | Pemuat berhenti kode 1, jumlah kunci dan `glc:current` tidak berubah | `muat_ulang_redis.log` bagian 5 |
| Isi setiap HASH, anggota dan skor sorted set | Sama dengan CSV asli (dibaca pustaka `csv`, bukan Spark) | `docs/bukti/muat_redis.log` bagian 4 |
| Pemeriksaan bisa gagal | Delapan kerusakan buatan (nilai diubah, field dihapus, `tahun` bocor, skor diubah, anggota dihapus, `glc:current` hilang, `glc:current` salah, HASH ekstra) terdeteksi satu per satu | `docs/bukti/muat_redis.log` bagian 4 |
| Ekspor menolak tanpa penanda | `ekspor.py` berhenti kode 1 saat `glc:current` tidak ada | `docs/bukti/muat_redis.log` bagian 1 |
| Ekspor ke CSV | 11.033 record, 31 kolom | `docs/bukti/ekspor_redis.log` |
| Round-trip Redis dengan `cek_roundtrip.py` | LULUS, pemeriksaan 0 sampai 7 | `docs/bukti/roundtrip_redis.md` |
| Hash acuan Data Collection Engineer | 11.033 cocok, 0 selisih, 7 dari 7 record multiline utuh | `docs/bukti/periksa_hash_acuan.log` |
| Redis dirusak lalu diekspor | `cek_roundtrip.py` dan `hash_acuan.py` sama-sama GAGAL | `docs/bukti/ekspor_redis.log` bagian 2 |
| Container Redis dimulai ulang | 11.035 kunci, `glc:current` = 0, ekspor dan round-trip tetap LULUS | `docs/bukti/muat_redis.log` bagian 5 |
| Pemetaan aturan dan ekspor | Uji unit tanpa Spark dan tanpa Redis | `tests/test_redis_loader.py` dan `tests/test_redis_ekspor.py` |
| Uji asap baca: lookup `event_id` dan top 10 korban jiwa | Jawaban Redis sama dengan Delta dan Parquet, dan sama dengan hitungan langsung dari CSV. Lima kerusakan buatan di Redis terdeteksi | `docs/bukti/uji_asap.log` dan `uji_asap_negatif.log` |
| Pemeriksaan gate hari 5 | 11.033 HASH, sorted set 9.648 anggota, `glc:current` = 0, ekspor LULUS round-trip dan hash acuan | `docs/bukti/verifikasi_gate_uts.log` |
| AOF | `appendonly` yes dan `appendfsync` everysec | `docs/bukti/smoke_redis.log` dan `docs/bukti/muat_redis.log` bagian 3 |

Belum terbukti (keterbatasan UTS, dikerjakan di UAS atau dicatat sebagai batas):

- Muat ulang yang terputus di tengah penulisan (misalnya komputer mati). Penanda `glc:current` ditulis paling akhir sehingga tidak menunjuk data setengah jadi, tetapi kegagalan di tengah penulisan belum disimulasikan.
- Ketahanan terhadap matinya komputer saat AOF ditulis. Yang diuji hanya `docker compose restart redis`.
- Muat dari Delta yang sudah punya versi lebih dari 0 (UAS).
- Semua uji dijalankan hanya di Windows 11 dengan Docker Desktop.

## Bagian Redis untuk laporan UTS

Redis dipakai sebagai lapisan sajian di memori untuk pertanyaan yang butuh jawaban cepat, yaitu mengambil satu kejadian menurut `event_id` dan membaca peringkat korban jiwa. Redis bukan sumber data. Ia hanya turunan dari Delta Lake versi 0, sehingga kalau isinya rusak, Redis dibangun ulang dari Delta dan tidak diperbaiki langsung.
Dalam percobaan ini Redis 7.4.12 berjalan sebagai satu instance di Docker dengan persistensi AOF dan `appendfsync everysec`. Itu satu mesin, bukan klaster. Pemetaan ke kategori penyimpanan pada Tugas 1 mengikuti tab Rancangan dan tidak diulang di sini.

Pada tahap UTS, tiap kejadian (11.033 record) disimpan sebagai satu HASH dengan kunci `glc:v0:event:{event_id}` yang berisi kolom asli yang tidak kosong, dengan nilai berupa teks persis seperti di CSV. Kolom kosong tidak disimpan dan dikembalikan sebagai string kosong saat ekspor. Satu sorted set `glc:v0:z:fatality` menyimpan 9.648 kejadian yang `fatality_count`-nya terisi, dengan skor berupa angka. Penanda `glc:current` bernilai 0 menunjukkan versi Delta yang sedang dipakai dan ditulis paling akhir, hanya setelah data lulus diperiksa.

Pembuktiannya adalah round-trip: semua HASH dibaca kembali, diekspor ke CSV, lalu dibandingkan dengan CSV asli. Jumlah record, himpunan `event_id`, SHA-256 setiap record, 7 record multiline, dan jumlah nilai kosong di 31 kolom semuanya identik. Delapan kerusakan buatan pada Redis terdeteksi satu per satu, muat ulang yang dijalankan berulang kali tidak menggandakan data (hitungan tetap 11.035 kunci), dan data bertahan setelah container Redis dimulai ulang. Uji baca lookup dan peringkat korban jiwa memberi jawaban yang sama dengan Delta dan Parquet.

Hasil ini baru membuktikan jalur masuk dan keluar yang benar pada satu mesin. Pemetaan ringkas yang tidak menyimpan teks panjang, muat dari Delta yang sudah punya versi lebih dari 0, dan perilaku saat komputer mati ketika AOF sedang ditulis diputuskan atau diuji pada UAS. Tidak ada angka kecepatan yang diklaim di UTS.
