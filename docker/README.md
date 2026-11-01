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
jadi data HDFS hilang kalau container dihapus (`docker compose down`) dan juga kalau dinyalakan ulang dengan `docker compose stop` lalu `start`. NameNode memformat ulang direktorinya setiap kali dinyalakan (log: `-format -force`). DataNode lama lalu keluar dengan `Incompatible clusterIDs` dan statusnya `Exited (0)`. Muat ulang dari CSV memakai skrip hari 2. Yang diuji Project Lead pada 1 November 2026 (Windows 11, Docker Desktop) adalah `stop` lalu `start`. Memulai ulang Docker Desktop atau komputer menyalakan container dengan cara yang sama, tetapi belum diuji langsung.

## Batas sumber daya

Setiap layanan (`namenode`, `datanode`, `redis`, `spark`) dibatasi 4 GB RAM dan 2 CPU dengan `mem_limit` dan `cpus`, nilainya sama supaya tidak ada storage yang diuntungkan (D24).
Ubah lewat variabel lingkungan atau berkas `.env` di akar repositori, misalnya `BATAS_RAM=6g` dan `BATAS_CPU=3`. Nilai harus sama untuk semua layanan, jadi jangan menimpa satu layanan saja.
Batas ini tidak mengubah hasil UTS. Spesifikasi mesin dan nilai batas untuk pengujian resmi dicatat di UAS.

## Perintah dasar (jalankan dari akar repositori)

```
docker compose up -d --build     # nyalakan semuanya (pertama kali lama karena mengunduh image)
docker compose ps                # status layanan
docker compose logs -f namenode  # log satu layanan
docker compose down              # matikan dan hapus container (data HDFS hilang)
docker compose stop / start      # TIDAK menjaga data HDFS dan membuat DataNode keluar. Jangan dipakai, lihat tabel masalah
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
| `datanode` berstatus `Exited (0)` dan `/glc` kosong setelah `stop` lalu `start` (kemungkinan sama setelah Docker atau komputer dimulai ulang) | NameNode memformat ulang direktorinya setiap dinyalakan, clusterID DataNode lama tidak cocok lagi (`Incompatible clusterIDs`) | `docker compose down`, lalu `docker compose up -d`, tunggu NameNode healthy, jalankan `python scripts/salin_ke_hdfs.py`, lalu muat ulang Delta, Parquet, dan Redis |
| `namenode` keluar sendiri | Direktori NameNode gagal diformat atau izin | `docker compose logs namenode`. Coba `docker compose down` lalu `up` lagi |
| DataNode tidak muncul di `dfsadmin -report` | DataNode belum mendaftar | Tunggu sekitar satu menit, lalu cek `docker compose logs datanode` |
| `spark` gagal menulis ke HDFS dengan kesalahan izin | Pengaturan izin tidak terbaca | Pastikan `hadoop.env` terpakai dan `dfs.permissions.enabled=false` |
| Pembacaan HDFS dari Spark gagal dengan nama host DataNode | Host `datanode` tidak terselesaikan | Pastikan semua layanan di jaringan compose yang sama |
| Unduhan jar Delta gagal saat Spark pertama kali jalan | Tidak ada internet atau proxy | Jalankan lagi dengan internet. Jar tersimpan di volume `ivy_cache` |
| Container berhenti dengan kode keluar 137 atau job Spark mati karena kehabisan memori | Melewati `mem_limit` (4 GB bawaan), atau memori Docker terlalu kecil | Naikkan memori Docker Desktop ke 6 GB atau lebih, turunkan `SPARK_DRIVER_MEMORY` dan `SHUFFLE_PARTITIONS` di compose |
| Berkas `.sh` gagal jalan di Linux | Akhir baris CRLF dari Windows | `.gitattributes` memaksa LF. Clone ulang setelah berkas itu ada |

Status verifikasi konfigurasi ini dicatat di `docs/versi.md`. Semua komponen di tabel itu sudah terverifikasi pada 29 dan 30 Oktober 2026.
