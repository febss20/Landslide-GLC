# Paket pengumpulan UAS

Dasar D33. Target pengumpulan 30 November 2026. Kandidat dibekukan 28 November dan diperiksa 29 November. Jadwal presentasi resmi tetap mengikuti PJ kelas. Diperbarui pada 21 November 2026 untuk mencatat indeks berkas hasil dan bukti aktual di repositori beserta pekerjaan yang masih terbuka.

## 1. Dua status yang terpisah

| Status | Keadaan saat ini | Syarat |
|---|---|---|
| Paket dokumentasi siap dikumpulkan | **Belum siap** | DOC01 sampai DOC06 terpenuhi seluruhnya, termasuk laporan PDF ter-render, bukti latihan/video, verifikasi ketentuan dataset, dan tinjauan manusia dengan nama, tanggal, serta hash |
| Implementasi UAS selesai | **Belum selesai** | Seluruh pemeriksaan inti C01 sampai C76, C90 sampai C91, C98 sampai C99 (`benchmark/periksa_uas.py --minggu 2 --ketat`), uji README dari clone bersih, penutupan media/slide, serta syarat bagian 11 terpenuhi |

Seluruh kartu implementasi inti (`T0` sampai `T7`, `M1`, `L1`, `U1`, `Q1` sampai `Q6`, `A1` sampai `B4`, `D1` sampai `D5`, `H`, `V`, bukti repo `P02` sampai `P05`) dan ketiga kartu cadangan (`G1`, `P1`, `K1`) sudah memiliki kode, hasil di `results/`, dan log bukti di `docs/bukti/uas/`. GDocs, slide, laporan PDF, dan video tetap ditunda sesuai arahan Project Lead. Tag `uas-final` tidak dipasang saat menyiapkan dokumen ini.

## 2. Kerangka laporan utama

Batas persiapan maksimal 10 halaman termasuk cover adalah strategi konservatif dari D33. Tidak ada klaim lampiran pasti dikecualikan dari ketentuan dosen. Jumlah halaman nyata wajib diperiksa pada PDF hasil render.

| Bagian | Isi | Target alokasi halaman | Sumber angka di repo |
|---|---|---|---|
| Cover | Judul, anggota dan peran, versi dokumen | 1 | Identitas kelompok dan manifest bagian 4 |
| Kasus dan data | Masalah, pengguna, ukuran keberhasilan, sumber dan 5V | 2 | `docs/lifecycle-uas.md`, `docs/data.md`, `docs/profil-data.md` |
| Penyimpanan dan pemrosesan | Diagram testbed, konfigurasi, instalasi ringkas, alasan teknologi, mode Spark dan bukti pemrosesan | 2 | `docs/mesin.md`, `docs/bukti/uas/pemrosesan_spark.log`, `docs/bukti/uas/pemrosesan/` |
| Hasil analisis dan visualisasi | Hasil inti A1 sampai B4, H1 sampai H5, v0 dibanding v5, dashboard dan batas klaim | 3 | `docs/analisis-uas.md`, `results/ringkasan.csv`, `results/hipotesis.md`, `results/analitik/grafik/*.png`, `docs/bukti/uas/D2_D5_dashboard.log` |
| Pemanfaatan, risiko, kesimpulan dan sumber | Lifecycle 9 tahap, 3 skenario pemanfaatan, keterbatasan, cadangan yang belum dikerjakan, rujukan bukti | 2 | `docs/lifecycle-uas.md`, `docs/hasil-revisi.md`, `results/ukuran.csv`, `results/load.csv` |

Alokasi ini adalah batas penulisan, bukan jumlah halaman yang sudah dihasilkan. Sumber angka diletakkan dekat klaim, bukan hanya daftar pustaka umum. Dokumentasi rinci tetap disimpan pada repo dan paket bukti terpisah.

## 3. Rencana presentasi lokal

GDocs dan slide ditunda sampai repo jelas. Tabel ini hanya pembagian waktu untuk latihan yang akan datang, bukan bukti durasi aktual.

| Bagian | Target menit termasuk video |
|---|---|
| Kasus, pengguna, ukuran keberhasilan | 1 |
| Data dan 5V | 2 |
| Penyimpanan dan konfigurasi testbed | 2 |
| Pemrosesan dan bukti eksekusi | 2 |
| Analisis dan visualisasi | 2 |
| Pemanfaatan, risiko dan kesimpulan | 1 |

Video dipotong sesuai bagian, bukan diputar utuh lalu menambah durasi di luar 10 menit. Materi tambahan 5 menit disiapkan terpisah hanya jika alokasi kelas membolehkan. Waktu perpindahan pembicara termasuk latihan. Tidak ada slide atau video yang dibuat atau diubah melalui penulisan dokumen ini.

## 4. Manifest pengumpulan

Belum ada paket akhir yang dibekukan atau dikumpulkan. Bagian 4.1 mencatat status elemen pengumpulan secara jujur, sedangkan Bagian 4.2 mencatat indeks berkas aktual di repositori saat ini beserta ukuran dan SHA-256 yang dapat diverifikasi otomatis oleh `benchmark/periksa_uas.py --paket`.

### 4.1 Status elemen pengumpulan

| Elemen | Keadaan sekarang |
|---|---|
| Versi paket dan tanggal pembekuan | Belum ditetapkan (kandidat dibekukan 28 November 2026) |
| Komit sumber kode serta keadaan working tree | Dicatat dari keadaan nyata saat pembekuan paket |
| Laporan utama, PDF dan SHA-256 | Draf Markdown tersedia (`docs/laporan-uas-ringkas.md` dan `docs/laporan-uas-lengkap.md`), PDF belum dirender |
| Indeks `results/` dan dokumen bukti beserta SHA-256 | Tersusun pada Bagian 4.2 dari hasil eksperimen inti lengkap |
| Video, komit implementasi yang direkam dan durasi | Belum diverifikasi untuk paket UAS |
| Jumlah halaman hasil render | Belum diukur |
| Durasi latihan utuh | Belum diukur |
| Peninjau, tanggal, hash berkas yang ditinjau | Belum dilakukan (Menunggu tinjauan manusia) |
| Kanal dan bukti pengumpulan | Belum ada |
| Daftar pekerjaan belum selesai | Pemeriksaan `README_dari_nol.log`, laporan PDF, slide/video, latihan durasi, verifikasi ketentuan dataset oleh DCE, serta tinjauan manusia DOC01 sampai DOC06 |

### 4.2 Indeks kandidat berkas `results/` dan dokumen bukti inti

Seluruh SHA-256 berikut dihitung langsung dari berkas aktual di repositori pada 23 November 2026. Data mentah (`data/raw/`), data generated (`data/generated/`), kredensial, serta cache tidak dimasukkan ke paket pengumpulan.

| Berkas | Ukuran (byte) | SHA-256 |
|---|---:|---|
| `results/load.csv` | 2980 | `b9db5b29fb9759030f9bec136c6a374e9d94edd95d364a9ed5c453ca48994d32` |
| `results/ukuran.csv` | 4420 | `d3229b57b217b58cbc585c30d5c6ea5fb5bf0b2a8df225ef38f682bd5f20464b` |
| `results/q1_q3.csv` | 38897 | `fb932d1ffda68b22e99e42378bf802bc2c75d50d85a1a861ef32856a8393f59c` |
| `results/q4.csv` | 11590 | `faf15385a1646b96cc361a4939de2f134df7e564ff2cd94c38417908e05f7141` |
| `results/q5.csv` | 4297 | `423570ac25d96063836e885948c1bf8e272fda9a309b456f540b754a38043e51` |
| `results/q6.csv` | 8197 | `b1dd2128170fe12b7a7cb197f62eaeaf316bb4c2e7f8fddca962fa5a0b0bf06f` |
| `results/ringkasan.csv` | 5562 | `de075ec475422be16d2d74c010518021492f137dd7be9ccc94ddf3ecd86efdb8` |
| `results/hipotesis.md` | 8737 | `00f22a4e459f556b3b0fe5110e3a64b0660839c941a86a3e4661123ff698c4ac` |
| `results/gagal_tulis.md` | 1596 | `6bb3acc9e37cee809d5d3bb2c53de74742e80171ad2d02088bca181f28a91263` |
| `results/pemulihan.csv` | 571 | `0381f573e36378657c20e10b927b7f2400062925913def5348ea7fe1be532fe9` |
| `results/konkurensi.csv` | 2642 | `530c6d8cf5ca8a8c6e61726b5499daa00da1a0a50f735433a771752297ac1e2e` |
| `docs/hasil-revisi.md` | 6596 | `b2d4c6d88fca82b3a892274815be9b5b9a7a008937df588be1845e3945dede89` |
| `docs/analisis-uas.md` | 20214 | `23d36996aba2204bb9356b04f30c4010ab9812771b53a87f4710063c0ed9e029` |
| `docs/lifecycle-uas.md` | 18464 | `507598b27f5b5ea6c3a7219b5273d99168217db055d2fa8a5becbb1db11e56f0` |
| `docs/lampiran-penelusuran-uas.md` | 6555 | `c2ee19a6d65a7b6a0916cb5fe00ba29b564a7c5c4d47c3128699ab9e050dd77d` |
| `docs/bukti/uas/dashboard/d1_ringkasan.png` | 204744 | `e66b0c0a64e626390b44064e8188601760b9f10052e60588d514a4b213ca4045` |
| `docs/bukti/uas/dashboard/d2_negara.png` | 179674 | `e80a18315d0f20ec59a5e95d818d1b1923262cd377f7c75069c893657e8c5e63` |
| `docs/bukti/uas/dashboard/d3_pola.png` | 180635 | `fa23a8d4b547e755371df24280f214b977cb3faad4b46a9c14f302852419282b` |
| `docs/bukti/uas/dashboard/d4_pelaporan.png` | 198531 | `d7ef571df67c22e7c9e28f3eab85f46a43256ab7ea3de5e2d87bb6e46941ec25` |
| `docs/bukti/uas/dashboard/d5_versi.png` | 250520 | `79251d65f3fa0561714a0ec77aadf9e9f6267738c182323bf093c0e2476201a9` |
| `docs/laporan-uas-lengkap.md` | 68610 | `1ebf8e6d50be91a3e4ad4ea09f80a1bac587ac1a52e8383e595b71deff70710f` |
| `docs/laporan-uas-ringkas.md` | 21909 | `0705a77993661a67bd2beb54d375ad6f62bee0ee41f2f8c0e35e37ab54d713d6` |

Selain berkas tabel di atas, paket bukti mencakup 11 CSV agregat di `results/analitik/*.csv`, 9 grafik statis di `results/analitik/grafik/*.png`, 40 berkas pemantauan M1 di `results/docker_stats/*.csv`, bukti eksekusi paralel Spark di `docs/bukti/uas/pemrosesan_spark.log` dan `docs/bukti/uas/pemrosesan/`, serta seluruh log kartu di `docs/bukti/uas/`.

Perintah verifikasi hash dari akar repo:

```powershell
git rev-parse HEAD
git status --short
Get-FileHash -Algorithm SHA256 -LiteralPath 'results/hipotesis.md'
```

Setiap revisi setelah pengumpulan mempunyai manifest sendiri dan menyebut versi yang digantikan. Jangan menimpa manifest yang sudah dikumpulkan.

## 5. Pemeriksaan kesiapan

| Cek | Status saat ini | Yang sudah tersedia | Yang masih dibutuhkan |
|---|---|---|---|
| DOC01 | Menunggu sinkronisasi eksternal | D33, jadwal pemulihan bagian 6, tenggat 30 November, X01 sampai X05, serta sinkronisasi repo lengkap | Sinkronisasi eksternal GDocs/slide (ditunda atas arahan Project Lead) dan tinjauan manusia |
| DOC02 | Menunggu tinjauan manusia | Bukti eksekusi paralel Spark nyata (`docs/bukti/uas/pemrosesan_spark.log` dan `docs/bukti/uas/pemrosesan/q4_s4_delta_v0_{explain.txt,jobs.json,stages.json}`), metadata, action selesai, dan 2 task bersamaan | Tinjauan manusia atas kesesuaian rencana fisik dan bukti task |
| DOC03 | Menunggu tinjauan manusia | 9 entri lengkap A1 sampai B4 (v0 dan v5) pada `docs/analisis-uas.md` beserta sumber, jumlah observasi, grafik, interpretasi, dan batas kesimpulan | Tinjauan manusia atas kebenaran makna narasi (dengan nama, tanggal, dan hash) |
| DOC04 | Menunggu tinjauan visual dan teks | 18 uji AppTest D1 sampai D5 (v0, v5, validasi versi sumber, kosong dibedakan dari nol, batas R1 dan R3 sampai R5), uji gagal D2 (`docs/bukti/uas/D2_D5_dashboard.log`), serta 5 tangkapan layar nyata di `docs/bukti/uas/dashboard/d1_ringkasan.png` sampai `d5_versi.png` | Tinjauan teks dan visual oleh manusia |
| DOC05 | Menunggu tinjauan manusia dan verifikasi DCE | 9 tahap lifecycle, analisis 5V, 3 skenario pemanfaatan aktual, jejak provenance, dan batas keamanan tertulis pada `docs/lifecycle-uas.md` | Verifikasi ulang ketentuan penggunaan dataset daring oleh DCE dan tinjauan manusia |
| DOC06 | Belum terbukti | Indeks kandidat `results/` dan dokumen bukti beserta SHA-256 aktual pada Bagian 4.2 | Render PDF laporan maksimal 10 halaman, pengukuran jumlah halaman, rekaman video versi UAS, latihan durasi 10 menit, dan tinjauan manusia |

Pemeriksa otomatis DOC01 sampai DOC06 (`python benchmark/periksa_uas.py --paket`) dan pemeriksaan implementasi inti (`--minggu 1`, `--minggu 2`, `--cek`, `--data`, `--ketat`) diwujudkan pada kartu V dan selalu mencetak status paket dokumentasi secara terpisah dari status implementasi.

## 6. Pertentangan ketentuan

X01 sampai X05 tetap dirujuk dari `docs/rencana-penyesuaian-uas-19-11-2026.md`. Pengumpulan 30 November dipersiapkan tanpa menunggu penyelesaian perbedaan ketentuan. Tidak ada klaim bahwa laporan seminggu setelah presentasi adalah pengumpulan kedua yang pasti atau bahwa batas 10 halaman berlaku hanya pada isi.
