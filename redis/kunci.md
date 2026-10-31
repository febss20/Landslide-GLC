# Kunci Redis (UTS)

Redis di UTS adalah lapisan sajian di memori. Isinya turunan satu versi data mentah dan dibaca balik seluruhnya.
Pemetaan mengikuti `docs/kontrak-teknis.md` bagian 5 dan keputusan D4 sampai D7. Nama kunci berasal dari `common/config.py`.

Status dokumen: hari 2 (prototipe). Sumber muat sementara adalah Parquet baseline. Bagian yang menunggu hari 3 sampai 5 ditandai.

## Kunci

| Kunci | Tipe | Isi | Jumlah |
|---|---|---|---|
| `glc:v0:event:{event_id}` | HASH | Semua kolom asli yang tidak kosong. Nilai berupa teks persis seperti di CSV | 11.033 |
| `glc:v0:z:fatality` | Sorted set | Anggota `event_id`, skor `fatality_count` sebagai angka | 9.648 |
| `glc:current` | STRING | Nomor versi Delta yang aktif, bernilai `0`. Ditulis pemuat final (hari 3), tidak oleh prototipe | 1 (setelah hari 3) |

Jumlah kunci di database setelah prototipe dimuat: 11.034 (11.033 HASH dan 1 sorted set).
Setelah pemuat final (hari 3) menulis `glc:current`: 11.035.

Contoh isi (nilai nyata dari data, dibaca dengan `redis-cli`):

| Perintah | Hasil |
|---|---|
| `HLEN glc:v0:event:955` | 27 (31 kolom dikurangi `event_time`, `storm_name`, `photo_link`, dan `notes` yang kosong) |
| `HEXISTS glc:v0:event:955 event_time` | 0 (kolom kosong tidak disimpan) |
| `HEXISTS glc:v0:event:955 tahun` | 0 (kolom partisi bukan bagian dari HASH) |
| `ZREVRANGE glc:v0:z:fatality 0 2 WITHSCORES` | `4924` skor 5000, `6009` skor 2100, `2218` skor 1765 |
| `EXISTS glc:v0:event:236` dan `ZSCORE glc:v0:z:fatality 236` | 1 dan kosong. Event 236 tidak punya `fatality_count`, jadi ada HASH tetapi bukan anggota sorted set |

## Aturan

- Kolom kosong atau NULL tidak disimpan di HASH. Saat ekspor, field yang tidak ada diisi string kosong (D4).
  Kosong berarti NULL atau string kosong. Nilai berisi spasi saja dan nilai `0` bukan kosong, jadi disimpan.
- Isi sel tidak diubah: tidak ada trim, tidak ada penyeragaman huruf, tidak ada pengubahan format. Teks multiline dan non-ASCII disimpan apa adanya.
- Kolom `tahun` tidak masuk HASH. Itu kolom partisi dan bukan bagian dari 31 kolom asli (D3).
- Sorted set hanya berisi baris yang `fatality_count`-nya terisi. 11.033 dikurangi 1.385 kosong sama dengan 9.648 (D6).
  Skor `0` tetap anggota.
- Skor sorted set berupa angka (D7). Nilai `fatality_count` di HASH tetap teks. Pemuat berhenti dengan pesan galat yang menyebut `event_id` kalau ada nilai yang tidak bisa menjadi bilangan terhingga.
- Semua 31 kolom masuk HASH agar ekspor bisa dibandingkan baris demi baris. Pemetaan ringkas ditentukan ulang di UAS (D5).
- `event_id` yang kosong atau ganda di sumber membuat pemuat berhenti. Dua baris dengan id sama tidak boleh saling menimpa tanpa terlihat.
- Muat ulang aman: pemuat menghapus dengan `UNLINK` semua kunci berawalan `glc:v0:` dan juga `glc:current`, lalu menulis ulang (D22).
  Kunci di luar awalan itu, seperti `glc:smoke:*` milik `smoke_test.py`, tidak disentuh.
- `glc:current` ditulis paling akhir, hanya oleh pemuat yang membaca Delta `versionAsOf 0`. Kalau muat gagal di tengah jalan, penanda tidak ada, sehingga data setengah jadi tidak terlihat seperti versi yang aktif (D22).
- Redis hanya turunan satu sumber. Kalau datanya rusak, bangun ulang dengan menjalankan `redis/loader.py`. Jangan perbaiki langsung di Redis.

## Muat dan baca balik

```
docker compose exec -T spark python redis/loader.py
```

Jalankan dari akar repositori dan jangan dengan `python -m` (D11). Prasyarat: Parquet sudah ada di HDFS (`python parquet/muat_raw.py`). Kalau belum ada, pemuat berhenti dengan kode 1 dan tidak menyentuh Redis.

Prototipe hari 2 (`redis/loader.py`):

1. Membaca 31 kolom asli dari Parquet baseline dengan Spark (kolom `tahun` tidak ikut).
2. Menyiapkan HASH dan anggota sorted set di memori, dan berhenti kalau ada `event_id` kosong, `event_id` ganda, atau skor yang bukan angka.
3. `UNLINK` semua kunci `glc:v0:*` dan `glc:current`.
4. Menulis HASH lewat pipeline per 500 baris, lalu sorted set per 500 anggota.
5. Membaca balik Redis dan membandingkannya dengan baris sumber (tujuh pemeriksaan di bawah). Kode keluar 1 kalau ada yang gagal.

`glc:current` tidak ditulis di prototipe karena penanda itu berarti versi Delta yang aktif, sedangkan sumber prototipe adalah Parquet.

Yang berubah di pemuat final (hari 3): sumbernya Delta `versionAsOf 0` dan `glc:current` = 0 ditulis paling akhir. Pemetaan dan pemeriksaan tidak berubah.
`redis/ekspor.py` (hari 3) membaca semua HASH `glc:v0:event:*` dan menulis `exports/redis/glc_redis.csv`.

## Hasil verifikasi (hari 2)

| Pemeriksaan | Hasil | Bukti |
|---|---|---|
| Muat tiga kali berturut-turut | Tiga kali LULUS. Jumlah akhir tetap sama: 11.033 HASH dan 9.648 anggota. Run pertama men-`UNLINK` 11.035 kunci lama, run berikutnya 11.034 | `docs/bukti/muat_redis_prototipe.log` bagian 1 |
| Isi setiap HASH sama dengan sumber | Semua 11.033 HASH cocok dengan CSV asli (dibaca pustaka `csv`, bukan Spark) | `docs/bukti/muat_redis_prototipe.log` bagian 2 |
| Anggota dan skor sorted set | 9.648 anggota dan skornya sama dengan baris sumber yang `fatality_count`-nya terisi | `docs/bukti/muat_redis_prototipe.log` bagian 2 |
| Pemeriksaan bisa gagal | Tujuh kerusakan buatan (nilai diubah, field dihapus, `tahun` bocor, skor diubah, anggota dihapus, `glc:current` ditulis, HASH ekstra) terdeteksi satu per satu | `docs/bukti/muat_redis_prototipe.log` bagian 2 |
| Pemetaan aturan | Uji unit tanpa Spark dan tanpa Redis: kosong, spasi, `0`, `tahun`, skor, id ganda, id kosong, hitungan pada CSV asli | `tests/test_redis_loader.py` |
| AOF | `appendonly` yes dan `appendfsync` everysec | `docs/bukti/smoke_redis.log` dan `docs/bukti/muat_redis_prototipe.log` bagian 3 |

Belum terbukti dan dikerjakan di hari berikutnya:

- Muat dari Delta `versionAsOf 0` dan `glc:current` = 0 (hari 3).
- Ekspor Redis ke CSV dan round-trip dengan `benchmark/cek_roundtrip.py` (hari 3).
- Muat ulang dari Delta dua kali tidak mengubah hasil (hari 4).
- Ketahanan data setelah container Redis dimulai ulang (AOF dibaca ulang). Belum diuji.
- Semua uji dijalankan hanya di Windows 11 dengan Docker Desktop.
