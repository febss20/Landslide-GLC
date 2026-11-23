# Mesin pengujian UAS

Diukur Project Lead bersama asisten pada 20 November 2026. Sumber pengukuran ada di `docs/bukti/uas/T0_lingkungan.log`.

| Komponen | Hasil |
|---|---|
| Model | ASUS TUF Dash F15 FX517ZC_FX517ZC |
| CPU | Intel Core i5-12450H, 8 core, 12 prosesor logis |
| RAM host | 33.962.700.800 byte |
| Sistem operasi | Windows 11 Home Single Language 10.0.26300 |
| Docker Engine | 29.1.3 |
| Docker Compose | v2.40.3-desktop.1 |
| CPU VM Docker | 12 |
| Memori VM Docker | 16.574.578.688 byte |
| Disk C | Kapasitas 475.145.793.536 byte, bebas 46.842.077.184 byte |
| Disk D | Kapasitas 314.853.814.272 byte, bebas 73.672.228.864 byte |
| Batas per layanan | RAM 4.294.967.296 byte dan NanoCpus 2.000.000.000 |

Angka ruang bebas adalah pengamatan saat persiapan, bukan jaminan kapasitas selama eksperimen. Lima batas layanan berjumlah 20 GiB, melebihi memori VM. Batas bukan reservasi memori. Dashboard harus dihentikan sebelum sesi benchmark dengan izin Project Lead.

Pada pemeriksaan awal stack belum memiliki container. Setelah dinyalakan, `/glc` belum ada. Redis database 0 berisi 11.035 kunci dan database 1 kosong. Tidak ada data UTS yang dimuat ulang pada T0.
