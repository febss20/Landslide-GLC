# Struktur penyimpanan UTS

UTS membahas satu hal: bagaimana data GLC disimpan dengan struktur dan teknologi tertentu. Dokumen ini merangkum bentuk fisik data di tiga storage setelah dimuat dari CSV mentah, tanpa cleaning.
Semua yang tertulis di sini diamati langsung pada 2 November 2026 dan buktinya ada di `docs/bukti/struktur_penyimpanan.log`.
Ukuran dan pemakaian memori adalah pengamatan, bukan angka kinerja resmi (D9). Angka resmi diukur di UAS.

Rincian per storage ada di `delta/catatan.md`, `parquet/README.md`, dan `redis/kunci.md`. Alasan memilih tiap teknologi ada di tab Rancangan.

## 1. Perbandingan satu halaman

| Hal | Delta Lake | HDFS + Parquet (baseline) | Redis |
|---|---|---|---|
| Kategori (Tugas 1) | Table format atau lakehouse | Sistem berkas terdistribusi dan format kolumnar | Key-value di memori |
| Lokasi | `hdfs://namenode:8020/glc/delta/glc` | `hdfs://namenode:8020/glc/parquet/glc_raw` | Container `redis`, database 0 |
| Bentuk data | Berkas Parquet Snappy ditambah transaction log `_delta_log` | Berkas Parquet Snappy tanpa log | HASH, sorted set, dan STRING |
| Isi | 11.033 baris, 31 kolom asli ditambah `tahun` | 11.033 baris, 31 kolom asli ditambah `tahun` | 11.033 HASH, 1 sorted set 9.648 anggota, 1 penanda versi |
| Partisi | 21 folder `tahun=YYYY` | 21 folder `tahun=YYYY` | Tidak ada. Satu HASH per kejadian |
| Jumlah objek | 21 berkas data dan 1 berkas log | 21 berkas data dan `_SUCCESS` | 11.035 kunci |
| Ukuran (pengamatan) | 4,2 MB termasuk log 65,7 KB | 4,1 MB | 26,86 MB memori, puncak 40,29 MB |
| Riwayat versi | Ya, hanya v0 di UTS | Tidak ada | Tidak ada. `glc:current` = 0 menandai versi Delta sumbernya |
| Persistensi | Replikasi HDFS 1 | Replikasi HDFS 1 | AOF dengan `appendfsync everysec` |
| Cara data keluar | `delta/baca_keluar.py` (`versionAsOf 0`) | `parquet/baca_keluar.py` | `redis/ekspor.py` |

Delta dan baseline sama-sama kolumnar di HDFS, sehingga selisihnya hanya lapisan transaction log. Redis berbeda kelas karena menyimpan struktur data per kunci di memori.

## 2. Tata letak di HDFS

```
/glc
  raw/
    Global_Landslide_Catalog_Export_rows.csv          8.479.717 byte, CSV mentah
  delta/glc/
    _delta_log/
      00000000000000000000.json                       67.304 byte, satu commit (v0)
      _commits/
    tahun=1988/ ... tahun=2017/                       21 folder, tiap folder satu part-*.c000.snappy.parquet
  parquet/glc_raw/
    _SUCCESS
    tahun=1988/ ... tahun=2017/                       21 folder, tiap folder satu part-*.c000.snappy.parquet
```

`hdfs fsck /glc` melaporkan HEALTHY, 45 berkas, 44 blok, replikasi bawaan 1, dan 0 blok under-replicated.
Folder `tahun=2010` berisi satu berkas 662.357 byte di Delta dan di Parquet. Ukuran berkas data kedua tabel sama karena isi dan cara tulisnya sama.

## 3. Delta Lake

- **Transaction log.** Hanya ada satu commit, `00000000000000000000.json`, berisi 24 aksi: 1 `commitInfo`, 1 `metaData`, 1 `protocol`, dan 21 `add` (satu per berkas data).
- **commitInfo.** Operasi `WRITE`, `numFiles` 21, `numOutputRows` 11.033, `numOutputBytes` 4.327.853.
- **metaData.** Kolom partisi `tahun`. Skema memuat 32 kolom dan semuanya bertipe `string`, termasuk `tahun`. Tidak ada konversi tipe (D2).
- **protocol.** Reader versi 1 dan writer versi 2.
- **Versi.** Hanya v0. Dibaca dengan `versionAsOf 0`. `VACUUM` tidak dijalankan. Versi v1 sampai v5 dibuat di UAS.
- **Muat ulang.** Folder tabel dihapus lalu ditulis dari awal, jadi riwayat tetap satu commit.

## 4. HDFS + Parquet

- **Tanpa log.** Tidak ada riwayat tabel, hanya berkas data dan penanda `_SUCCESS`.
- **Kompresi.** Semua 21 berkas berakhiran `.snappy.parquet`.
- **Skema.** Berkas data memuat 31 kolom asli bertipe `string`. Kolom `tahun` hanya ada di nama folder.
- **Perbedaan kecil dengan Delta.** Saat folder Parquet dibaca, Spark menurunkan `tahun` dari nama folder dan memberinya tipe `int`. Di Delta, `tahun` tersimpan sebagai `string` di skema log. Kolom ini tidak diekspor di kedua storage (D3), jadi tidak memengaruhi round-trip.

## 5. Redis

| Kunci | Tipe | Penyimpanan internal | Jumlah | Isi |
|---|---|---|---|---|
| `glc:v0:event:{event_id}` | HASH | `hashtable` | 11.033 | Kolom asli yang tidak kosong, nilainya teks persis seperti di CSV |
| `glc:v0:z:fatality` | Sorted set | `skiplist` | 1 kunci, 9.648 anggota | Anggota `event_id`, skor `fatality_count` sebagai angka |
| `glc:current` | STRING | | 1 | `0`, versi Delta yang menjadi sumber |

- **Field kosong tidak disimpan.** HASH kejadian 955 punya 27 dari 31 kolom. Empat yang tidak ada adalah `event_time`, `storm_name`, `photo_link`, dan `notes`, karena kosong di CSV. Saat ekspor, field yang tidak ada diisi string kosong (D4).
- **Sorted set hanya untuk baris yang punya korban jiwa.** Kejadian 236 punya HASH tetapi tidak menjadi anggota sorted set karena `fatality_count`-nya kosong. Tiga skor teratas: `4924` skor 5000, `6009` skor 2100, `2218` skor 1765.
- **Persistensi.** `appendonly yes` dan `appendfsync everysec`. Folder `/data/appendonlydir` berisi `appendonly.aof.4.base.rdb`, `appendonly.aof.4.incr.aof`, dan `appendonly.aof.manifest`. Berkas `incr.aof` berukuran sekitar 62 MB karena mencatat perintah tulis dari muat dan muat ulang sebelumnya.
- **Redis hanya turunan Delta v0.** Kalau rusak, bangun ulang dengan `redis/loader.py`.
- **Nama kunci UTS** berbeda dari Tabel 9 di Rancangan, yang berlaku di UAS (D23).

## 6. Pemetaan kolom CSV ke storage

| Kolom di CSV | Delta dan Parquet | Redis |
|---|---|---|
| 31 kolom asli | 31 kolom `string`, isi sel tidak diubah | Field HASH `string`, hanya yang tidak kosong |
| `event_id` | Kolom biasa | Bagian nama kunci HASH dan anggota sorted set |
| `fatality_count` | Kolom `string` | Field HASH `string`, dan skor angka di sorted set bila terisi |
| `event_date` | Kolom `string`. Tahunnya diturunkan menjadi `tahun` | Field HASH `string`. Tidak diturunkan |
| `tahun` (turunan, bukan kolom asli) | Kolom partisi dan folder `tahun=YYYY`. Tidak diekspor | Tidak ada |
| Sel kosong | `NULL` | Field tidak ada |
| 7 record dengan baris baru di dalam sel | Utuh, dibaca dengan `multiLine` | Utuh di nilai field |

## 7. Yang berbeda di UAS

Tipe data akan dikonversi setelah cleaning (tanggal, bilangan). Redis memakai rancangan kunci di Tabel 9 Rancangan dan hanya kolom ringkas. Delta bertambah menjadi v1 sampai v5, dan data bertambah menjadi S2 sampai S4. Lihat `docs/pekerjaan-uas.md`.

## 8. Cara memeriksa ulang

```
docker compose exec -T namenode hdfs dfs -ls -R /glc
docker compose exec -T namenode hdfs fsck /glc
docker compose exec -T namenode hdfs dfs -cat /glc/delta/glc/_delta_log/00000000000000000000.json
docker compose exec -T redis redis-cli type glc:v0:event:955
docker compose exec -T redis redis-cli hkeys glc:v0:event:955
docker compose exec -T redis redis-cli zrevrange glc:v0:z:fatality 0 2 withscores
docker compose exec -T redis redis-cli config get appendfsync
```

Isi HDFS hilang kalau container dibuat ulang atau Docker dimulai ulang (D15). Muat ulang dengan langkah 2 dan 3 di `README.md` sebelum memeriksa.
