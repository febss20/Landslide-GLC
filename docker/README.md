# docker/

Konfigurasi lingkungan UTS. Dipegang Project Lead. Berkas utamanya `docker-compose.yml` di root repositori.

| Berkas | Fungsi |
|---|---|
| `../docker-compose.yml` | Empat layanan: `namenode`, `datanode`, `redis`, `spark` |
| `spark/Dockerfile` | Image `spark`: Python 3.11, Java 17, paket dari `../requirements.txt` |
| `hadoop/hadoop.env` | Konfigurasi HDFS lewat variabel lingkungan (core-site dan hdfs-site) |

## Layanan

| Layanan | Image | Port di komputer | Keterangan |
|---|---|---|---|
| `namenode` | `apache/hadoop:3.3.6` | 9870 (web) | RPC 8020 hanya di jaringan compose. Folder `data/` terpasang di `/input` (baca saja). Jangan dipasang di `/data`, lihat tabel masalah |
| `datanode` | `apache/hadoop:3.3.6` | tidak ada | Replikasi 1 |
| `redis` | `redis:7` | 6379 | AOF aktif dengan `appendfsync everysec`. Data di volume `redis_data` |
| `spark` | dibangun dari `spark/Dockerfile` | 4040 (web Spark) | Seluruh repo terpasang di `/app`. Semua skrip Python dijalankan di sini |

Spark berjalan mode lokal (`local[*]`) di dalam container `spark`, bukan sebagai cluster. HDFS tidak memakai volume,
jadi data HDFS hilang kalau container dihapus (`docker compose down`). Muat ulang dari CSV memakai skrip hari 2.

## Perintah dasar (jalankan dari akar repositori)

```
docker compose up -d --build     # nyalakan semuanya (pertama kali lama karena mengunduh image)
docker compose ps                # status layanan
docker compose logs -f namenode  # log satu layanan
docker compose down              # matikan dan hapus container (data HDFS hilang)
docker compose down -v           # sekaligus hapus volume Redis dan cache jar
```

## Pemeriksaan cepat setelah menyala

```
docker compose exec namenode hdfs dfsadmin -report          # harus ada 1 DataNode live
docker compose exec namenode hdfs dfs -ls /                 # HDFS bisa dibaca
docker compose exec redis redis-cli ping                    # PONG
docker compose exec redis redis-cli config get appendfsync  # everysec
docker compose exec spark python -c "import pyspark, delta, redis; print(pyspark.__version__)"
```

Buka http://localhost:9870 untuk antarmuka web HDFS.

## Menjalankan skrip

```
docker compose exec spark python delta/muat_raw.py
```

Jalankan dari akar repositori. `PYTHONPATH=/app` sudah diatur, jadi `from common...` bisa diimpor.
Hasil ekspor muncul di folder `exports/` di komputer karena repo terpasang ke `/app`.

## Masalah yang mungkin muncul

| Gejala | Kemungkinan penyebab | Tindakan |
|---|---|---|
| `namenode` keluar dengan `chmod: changing permissions of '/data': Read-only file system`, DataNode terus mencoba menghubungi `namenode:8020` | Skrip start image `apache/hadoop` mengubah izin `/data`, jadi `/data` tidak boleh dipasang baca-saja | Pasang folder CSV di jalur lain (`/input`), lalu `docker compose down` dan `up -d` lagi |
| `namenode` keluar sendiri | Direktori NameNode gagal diformat atau izin | `docker compose logs namenode`. Coba `docker compose down` lalu `up` lagi |
| DataNode tidak muncul di `dfsadmin -report` | DataNode belum mendaftar | Tunggu sekitar satu menit, lalu cek `docker compose logs datanode` |
| `spark` gagal menulis ke HDFS dengan kesalahan izin | Pengaturan izin tidak terbaca | Pastikan `hadoop.env` terpakai dan `dfs.permissions.enabled=false` |
| Pembacaan HDFS dari Spark gagal dengan nama host DataNode | Host `datanode` tidak terselesaikan | Pastikan semua layanan di jaringan compose yang sama |
| Unduhan jar Delta gagal saat Spark pertama kali jalan | Tidak ada internet atau proxy | Jalankan lagi dengan internet. Jar tersimpan di volume `ivy_cache` |
| Job Spark mati karena kehabisan memori | Memori Docker terlalu kecil | Naikkan memori Docker Desktop ke 6 GB atau lebih, turunkan `SPARK_DRIVER_MEMORY` dan `SHUFFLE_PARTITIONS` di compose |
| Berkas `.sh` gagal jalan di Linux | Akhir baris CRLF dari Windows | `.gitattributes` memaksa LF. Clone ulang setelah berkas itu ada |

Status verifikasi konfigurasi ini dicatat di `docs/versi.md`. Sampai tabelnya diisi, anggap konfigurasi belum terbukti jalan.
