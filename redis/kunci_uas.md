# Kunci Redis UAS

Redis pada UAS adalah lapisan sajian di memori pada **database 1** (`REDIS_DB_UAS=1`), terpisah dari database 0 yang dipakai UTS (`redis/kunci.md`). Pemisahan database mencegah tabrakan awalan `glc:v0:*` dengan pemuat UTS (D30 U5). Nomor database ini hanya memisahkan keyspace, bukan kontrol otorisasi pengguna.

Pemuat `redis/muat_uas.py` menolak berjalan jika `REDIS_DB_UAS` bernilai 0.

## Daftar kunci

| Kunci | Tipe | Field dan nilai | Sumber |
|---|---|---|---|
| `glc:current` | STRING | Nomor versi aktif (`0` atau `5`), ditulis paling akhir hanya dengan `--jadikan-aktif` dan bila verifikasi lulus | Pemuat UAS |
| `glc:v{n}:ev:{event_id}` | HASH | `tanggal` (`yyyy-MM-dd HH:mm:ss` UTC), `tahun`, `kode`, `negara`, `kategori`, `pemicu`, `ukuran`, `korban`, `lat`, `lon`, `judul` | Delta `versionAsOf {n}` |
| `glc:v{n}:top:fatal` | Sorted set | Anggota `event_id`, skor `fatality_count` (hanya baris dengan korban terisi) | Delta `versionAsOf {n}` |
| `glc:v{n}:top:fatal:{kode}` | Sorted set | Sama dengan `top:fatal`, per kode negara (`XX` untuk negara kosong) | Delta `versionAsOf {n}` |
| `glc:v{n}:country:{kode}` | HASH | `jumlah`, `korban` (jumlah korban terisi), dan `pemicu:{nilai}` per pemicu (`kosong` bila pemicu null) | Delta `versionAsOf {n}` |
| `glc:v{n}:recent:{kode}` | Sorted set | Anggota `event_id`, skor detik epoch UTC dari `event_date` | Delta `versionAsOf {n}` |
| `glc:v{n}:kubus` | HASH | Field `tahun\|bulan\|kode\|kategori\|pemicu`, nilai `jumlah\|korban\|berkorban\|terisi` (hanya baris asli S1) | `/glc/agregat/kubus` (`--agregat`) |
| `glc:v{n}:sumber:tahun` | HASH | Field tahun, nilai jumlah `source_name` berbeda (hanya baris asli S1) | `/glc/agregat/b2` (`--agregat`) |
| `glc:v{n}:akurasi` | HASH | Field `kode\|location_accuracy`, nilai jumlah kejadian (hanya baris asli S1) | `/glc/agregat/akurasi` (`--agregat`) |
| `glc:selisih:v0:v5` | HASH | `baris_berubah`, `korban_v0`, `korban_v5`, `negara_kosong_v0`, `negara_kosong_v5`, `test_v0`, `test_v5`, `exact_v0`, `exact_v5`, `pemicu_unknown_v0`, `pemicu_unknown_v5` | `/glc/agregat/b3` (`--agregat`) |

## Pemetaan kolom ke field HASH `ev`

| Field Redis | Kolom Delta bersih | Aturan nilai kosong |
|---|---|---|
| `tanggal` | `event_date` | Wajib terisi, format `yyyy-MM-dd HH:mm:ss` UTC |
| `tahun` | `tahun` | Wajib terisi |
| `kode` | `country_code` | Tidak disimpan di HASH `ev` jika null (D4), ditulis `XX` pada nama kunci dan agregat |
| `negara` | `country_name` | Tidak disimpan jika null |
| `kategori` | `landslide_category` | Tidak disimpan jika null, ditulis `kosong` pada agregat |
| `pemicu` | `landslide_trigger` | Tidak disimpan jika null, ditulis `kosong` pada `country:{kode}` dan agregat |
| `ukuran` | `landslide_size` | Tidak disimpan jika null |
| `korban` | `fatality_count` | Tidak disimpan jika null. Nilai `0` tetap disimpan |
| `lat` | `latitude` | Wajib terisi |
| `lon` | `longitude` | Wajib terisi |
| `judul` | `event_title` | Tidak disimpan jika null |

Kolom teks panjang `event_description` tidak disimpan di Redis.

## Contoh perintah `redis-cli -n 1`

```
docker compose exec redis redis-cli -n 1 GET glc:current
docker compose exec redis redis-cli -n 1 HGETALL glc:v0:ev:4924
docker compose exec redis redis-cli -n 1 ZCARD glc:v0:top:fatal
docker compose exec redis redis-cli -n 1 ZREVRANGE glc:v0:top:fatal 0 9 WITHSCORES
docker compose exec redis redis-cli -n 1 HGETALL glc:v0:country:ID
docker compose exec redis redis-cli -n 1 ZREVRANGE glc:v0:recent:ID 0 19 WITHSCORES
docker compose exec redis redis-cli -n 1 HLEN glc:v0:kubus
docker compose exec redis redis-cli -n 1 HLEN glc:v0:akurasi
docker compose exec redis redis-cli -n 1 INFO memory
docker compose exec redis redis-cli -n 1 DBSIZE
```

## Cara muat ulang aman

1. Jalankan pemuat dari container `spark` tanpa `python -m` (D11):

```
docker compose exec -T spark python redis/muat_uas.py --skenario s4 --versi 0 --ulangan 3 --catat --log docs/bukti/uas/T6_s4_v0.log
docker compose exec -T spark python redis/muat_uas.py --skenario s1 --versi 0 --agregat --catat --log docs/bukti/uas/T6_s1_v0.log
docker compose exec -T spark python redis/muat_uas.py --skenario s1 --versi 5 --agregat --jadikan-aktif --catat --log docs/bukti/uas/T6_s1_v5.log
```

2. Pada awal tiap ulangan, pemuat menghapus hanya kunci `glc:v{versi}:*` dengan `SCAN` dan `UNLINK` per 1.000 kunci tanpa `KEYS` dan tanpa mengubah `glc:current`.
3. Baris Delta dialirkan memakai `toLocalIterator()` dan ditulis lewat pipeline per 1.000 baris, dengan pemeriksaan batas `used_memory` paling tinggi 3,5 GB setiap 50.000 baris.
4. `glc:current` hanya ditulis paling akhir bila opsi `--jadikan-aktif` diberikan dan seluruh verifikasi lulus.
5. Database 0 diperiksa sebelum dan sesudah muat agar kunci UTS tetap utuh.
