# Catatan pengambilan hasil resmi UAS

Berkas ini mencatat asal semua angka di `results/` dan log di `docs/bukti/uas/`, termasuk setiap bagian yang tidak berjalan persis menurut urutan README. Status penetapan lingkungan menunggu keputusan D34.

## Sumber

| Butir | Nilai |
|---|---|
| Kode | Clone bersih komit `b8fff2799c7e10dee41d24d83356d152f98ecb15`, tanpa perubahan kode |
| Mesin | Laptop Project Lead, Docker Compose dengan batas 4 GB RAM dan 2 CPU per layanan (D24) |
| Lingkungan | `UAS_ROOT=/glc/uas_demo`, `AGREGAT_ROOT=/glc/agregat_demo`, `REDIS_DB_UAS=3` |
| Shell | Git Bash dengan `MSYS_NO_PATHCONV=1` dan `MSYS2_ARG_CONV_EXCL="*"`, perintah dijalankan berurutan oleh skrip |
| Tahap pertama | 23 November 2026 pukul 01.15 sampai 03.22 UTC, 407 perintah README langkah 0 sampai 12 |
| Tahap kedua | 23 November 2026 pukul 03.25 sampai 03.40 UTC, perintah pengganti untuk langkah yang gagal |
| Pembuatan ulang log K5 | 23 November 2026 pukul 04.25 UTC |

Kepala setiap log mencatat perintah, waktu UTC, nilai lingkungan, dan SHA-256 kode. Log dari container menulis "Komit tidak tersedia di container" karena Git tidak terpasang di container. Komitnya sama dengan komit pada log yang dijalankan dari komputer.

## Penyimpangan dari urutan README

1. **Q5 varian terkumpul.** Pada tahap pertama, delapan perintah revisi terkumpul gagal karena README belum memuat langkah memuat v0 ke tabel sementara `q5_terkumpul`. Log yang gagal dihapus. Pada tahap kedua, untuk setiap skenario, tabel sementara dimuat dengan `muat_skenario.py --tujuan q5_terkumpul`, revisi Delta dan Parquet dijalankan dengan `--catat`, lalu jalur sementara dihapus. Pengukuran ini berlangsung sesudah langkah 11, bukan di langkah 6. Setiap perintah memakai sesi Spark baru.
2. **Pemantauan M1 Q5 terkumpul.** Empat berkas `results/docker_stats/Q5_terkumpul_s{n}_*.csv` terekam selama percobaan yang gagal (sekitar 10 detik per skenario), bukan selama pengukuran yang tercatat di `results/q5.csv`. Berkas ini tidak dipakai untuk angka mana pun.
3. **Uji K5 agregat S4.** Pada tahap kedua, pembandingan dijalankan sesudah agregasi v5, sehingga `results/analitik/` sudah memuat baris v5 dan K5 gagal. Log dibuat ulang: agregat v0 S4 ditulis ke `logs/t5_s4_uji`, lalu dibandingkan dengan salinan baris v0 dari `results/analitik/` di `logs/t5_v0_saja`. Perintahnya tercatat di kepala `T5_v0_k5_s4.log`.
4. **Pemeriksaan Q6.** `Q6_periksa.log` dibuat pada tahap kedua dengan `periksa_uas.py --cek C47`.
5. **Bukti AppTest dashboard.** `D2_D5_dashboard.log` dibuat pada tahap kedua mengikuti README langkah 10: uji AppTest lengkap, uji gagal D2 dengan nilai 354, lalu pemulihan dengan nilai 355. Baris KESIMPULAN ditulis oleh skrip setelah memeriksa kode keluar ketiga uji (0, 1, dan 0).
6. **Ringkasan dan hipotesis.** `ringkas.py` dan `nilai_hipotesis.py` dijalankan ulang pada tahap kedua, setelah `results/q5.csv` lengkap dan sesudah P1 serta K1.
7. **G1.** Baris `# KILL_DELTA` dan `# KILL_PARQUET` ditulis oleh skrip, bukan dengan tangan. Jumlah berkas `part-` baru sebelum kill (38 untuk Delta, 2 untuk Parquet) dihitung dari HDFS sebelum `pkill`. Skrip juga menulis tabel awal `results/gagal_tulis.md`, yang kemudian dilengkapi pada 23 November 2026 dengan keadaan berkas sesudah kill dan penjelasan temuan dari `G1_gagal_tulis.log`, sesuai README yang menetapkan berkas ini ditulis manual.
8. **Sesi M1 yang tidak ada.** Tidak ada sesi M1 untuk K1, dan tidak ada sesi tambahan `Q5_s1_parquet`. Pemeriksa C45 tidak mewajibkan keduanya.
9. **Log V.** Log `V_*.log` dari kedua tahap dihapus, lalu pemeriksaan otomatis dijalankan ulang satu kali pada keadaan akhir.
10. **Log pemeriksaan hasil yang dibuat ulang.** Empat log dari tahap pengembangan memeriksa `results/` lama, sehingga dihapus dan dibuat ulang terhadap hasil ini dengan pemeriksa yang ada di repositori: `L1_rekap.log` (`periksa_uas.py --cek C40 C45`), `Q5_periksa.log` (`periksa_uas.py --cek C37 C41` ditambah pemeriksaan HDFS bahwa jalur `q5_terkumpul` S1 sampai S4 sudah terhapus), `U1_r1_r5_periksa.log` (`ukuran.py --periksa --tahap-wajib semua`), dan `U1_v0_periksa.log` (`ukuran.py --periksa --tahap-wajib v0`). Versi lama `L1_rekap.log` memuat uji gagal salinan yang tidak diulang.

## Berkas yang bukan bagian pengukuran ini

Log uji negatif dan uji unit dari tahap pengembangan (`*_negatif.log`, `*_pengujian.log`, `T0_*`, dan log uji gagal lain), `T0_volume_compose.json`, serta tangkapan layar `dashboard/*.png` berasal dari lingkungan pengembangan sebelumnya. Berkas tersebut membuktikan perilaku kode saat diuji gagal dan tampilan dashboard. Berkas tersebut tidak dipakai untuk angka di `results/`.
