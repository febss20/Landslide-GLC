# Rencana penyesuaian UAS berdasarkan materi dan pertemuan 19 November 2026

Tanggal penyusunan: 20 November 2026.

Status: disahkan Project Lead pada 20 November 2026 melalui D33. UJ01 sampai UJ08 diterima sesuai rekomendasi pada bagian 12, termasuk penundaan UJ07. Penyesuaian repo diterapkan sesuai prasyarat kartu. GDocs dan slide ditunda secara eksplisit sampai repo jelas. Jadwal resmi kelas tidak ditetapkan oleh dokumen ini.

## 1. Tujuan dan cara memakai

Dokumen ini memetakan arahan terbaru ke pekerjaan yang masih harus diselesaikan. Rencana implementasi utama tetap `docs/rencana-implementasi-uas.md`. Hasil kerja dinilai dengan kriteria terima dan rubrik di dokumen rencana implementasi.

Urutan pemakaian:

1. Gunakan D33 untuk persetujuan bagian 12. Perubahan tambahan di luar keputusan itu tetap dicatat sebelum kontrak berubah.
2. Gunakan dokumen utama yang disinkronkan menurut P01. Jangan mengganti riwayat keputusan lama.
3. Kerjakan penyesuaian bersama kartu implementasi terkait, bukan sebagai proyek tambahan yang berdiri sendiri.
4. Simpan bukti nyata, lalu periksa daftar penutupan pada bagian 11.

Label yang dipakai:

- **Arahan eksplisit** berarti tertulis atau terucap dalam sumber yang disebut.
- **Interpretasi** berarti penerapan arahan ke proyek ini, bukan kutipan dosen.
- **Usulan** menandai asal pilihan dari penyusun. UJ01 sampai UJ08 sudah diputuskan melalui D33. Label usulan pada uraian awal dipertahankan sebagai jejak asal, bukan permintaan persetujuan ulang.

Tidak ada angka hasil eksperimen baru dalam dokumen ini. Semua tanggal kerja selain tenggat dari transkrip adalah target internal yang disahkan D33, bukan janji selesai atau jadwal resmi presentasi.

## 2. Sumber dan pertentangan

### 2.1 Sumber yang diperiksa

Sumber eksternal berada di `D:/KULIAH/KULIAH Y4/BIGDATA/`. Nomor halaman adalah nomor halaman PDF, bukan nomor bab di dalam materi. PDF berisi gambar, sehingga pembacaan memakai OCR. Halaman ketentuan presentasi dan Tugas 4 juga diperiksa secara visual.

| ID | Sumber | Bagian yang menjadi dasar |
|---|---|---|
| S01 | `info dan materi baru 19-11-2026.txt` | 10:43 sampai 15:01 untuk waktu dan pengumpulan, 17:41 untuk progres yang dipresentasikan, 24:36 sampai 35:46 untuk paralelisme, 38:38 untuk statistik sederhana |
| S02 | `5520203134-2023D_1788425775_ Materi 7_ Teorema CAP, ACID, dan BASE.pdf` | Halaman 2 sampai 5, transaksi, konsistensi, dan batas penjelasan CAP |
| S03 | `5520203134-2023D_1788425775_ Materi 8_ ...pdf` | Halaman 2 sampai 6, pemilihan storage, memori, dan lakehouse |
| S04 | `5520203134-2023D_1788425775_ Materi 9_ Pengantar Pemrosesan Big Data.pdf` | Halaman 2 sampai 6, paralel dan terdistribusi, batch, alur pemrosesan |
| S05 | `5520203134-2023D_1788425775_ Materi 10_...pdf` | Halaman 3 sampai 6, map, combine, shuffle, reduce, dan Spark |
| S06 | `5520203134-2023D_1788425775_ Materi 11_ Pemrosesan Realtime_ SCV, ESP, dan CEP.pdf` | Halaman 1 sampai 5, batch dibanding realtime, SCV, ESP, CEP |
| S07 | `5520203134-2023D_1788425775_ Materi 12_...pdf` | Halaman 2 sampai 4 untuk statistik dan Tugas 4 |
| S08 | `5520203134-2023D_1788425775_ Materi 13_...pdf` | Halaman 4 untuk lifecycle, rubrik, durasi, laporan. Halaman 5 untuk visualisasi |
| S09 | `docs/keputusan.md` | D28 sampai D32, lingkup, kontrak, persistensi, dan generator |
| S10 | `docs/rencana-implementasi-uas.md` | Kartu, kontrak hasil, jadwal bagian 6, dan penutupan bagian 11 |
| S11 | `docs/bukti/uas/T0_persistensi.log`, `T1_s1.log`, `T1_pengujian.log`, `T2_s4.log`, `T2_pengujian.log`, `T2_negatif.log` | Bukti tersimpan T0 sampai T2, bukan pengujian ulang dalam analisis ini |

Tab GDocs dan slide tidak dibaca ulang atau disunting pada pelaksanaan repo ini karena ditunda oleh Project Lead. Jika pengerjaan eksternal dilanjutkan, P01 wajib membaca versi terkininya sebelum menyunting. Jangan menganggap keadaan lama dalam percakapan sebagai isi terkini.

### 2.2 Arahan eksplisit dan tindakan persiapan

| ID | Arahan dan sumber | Dampak | Status tindakan |
|---|---|---|---|
| A01 | S01, 15:01: "tanggal 30 November ini semua kelompok itu mengumpulkan dokumentasi projectnya akan dipresentasikan" | Paket dokumentasi siap 30 November, tidak menunggu minggu kedua Desember | Arahan eksplisit |
| A02 | S01, 15:01: "Kalau mau lebih aman itu 30 sampai 4 Desember" | Persiapan memakai tanggal paling awal, jadwal kelompok menunggu koordinasi PJ | Arahan eksplisit, bukan tanggal presentasi yang sudah pasti |
| A03 | S01, 17:41: "hasil maksimal yang bisa kalian selesaikan sampai waktu presentasi" | Laporkan hasil yang tersedia dan kekurangannya dengan jujur | Tidak menghapus kriteria penutupan proyek |
| A04 | S08, halaman 4: sembilan tahap Big Data Analytics Lifecycle | Tambahkan pemetaan kebutuhan sampai pemanfaatan hasil | Arahan eksplisit |
| A05 | S08, halaman 4: analisis dan visualisasi berbobot 25 persen | Lindungi waktu untuk analitik dan interpretasi, bukan hanya benchmark | Interpretasi prioritas kerja dari rubrik |

| ID | Pertentangan atau ketidakpastian | Persiapan yang diusulkan | Yang tidak boleh disimpulkan |
|---|---|---|---|
| X01 | S01 menyebut 15 sampai 20 menit per kelompok. S08 menyebut 10 menit presentasi dan 5 menit tanya jawab. Brief sebelumnya memakai 15 menit presentasi dan demo ditambah 5 menit tanya jawab | Siapkan inti 10 menit termasuk video, tambahan 5 menit dipisahkan | Jangan menetapkan alokasi kelas sendiri |
| X02 | S01 meminta dokumentasi 30 November. S08 meminta laporan akhir paling lambat satu minggu setelah presentasi | Siapkan paket pada 30 November dan simpan revisi pascapresentasi dengan nomor versi | Belum terbukti bahwa ini dua pengumpulan yang berbeda |
| X03 | Brief sebelumnya meminta dokumentasi sedetail mungkin. S08 membatasi laporan akhir maksimal 10 halaman | Laporan utama mandiri maksimal 10 halaman dan paket bukti terpisah | Jangan menganggap lampiran otomatis bebas dari batas halaman |
| X04 | S07 halaman 4 meminta satu teknik statistik dan satu teknik ML dalam Tugas 4. D28 menetapkan proyek tanpa ML | Catat Tugas 4 sebagai tugas kuliah terpisah sambil memeriksa pengumuman pengumpulannya | Belum ada dasar bahwa proyek kelompok wajib menambah ML |
| X05 | Transkrip 08:57 menyebut Januari dalam pembahasan jadwal Desember | Gunakan kutipan 15:01 untuk rentang persiapan yang lebih jelas | Jangan menetapkan tenggat Januari dari potongan transkripsi tersebut |

Persiapan yang lebih ketat dapat dilakukan tanpa menunggu klarifikasi. Penetapan aturan resmi yang saling bertentangan tetap harus dicatat sebagai keputusan, bukan diselesaikan diam-diam.

## 3. Batas yang tetap dipertahankan

1. S1 sampai S4 tetap ada, termasuk uji kelayakan S4 lebih awal. Tidak ada pengurangan skenario otomatis.
2. Stack dan versi yang dikunci tetap. Satu DataNode dipakai untuk pengukuran resmi sesuai D28.
3. Analitik deskriptif dan diagnostik tetap, tanpa prediktif dan tanpa ML sebagai pilihan kelompok.
4. R1 sampai R5, pembandingan v0 dan v5, dan pemisahan data sintetis mengikuti kontrak yang disahkan.
5. H1 sampai H5 tidak diubah agar cocok dengan hasil. G1, P1, K1 tetap cadangan berurutan.
6. T0 sampai T2 tidak dibatalkan oleh materi baru. Log menunjukkan kartu tersebut selesai. Bukti lama tidak disebut sebagai pengujian ulang pada tanggal penyusunan dokumen ini.
7. D31 tetap berlaku untuk persistensi HDFS dan D32 untuk pembulatan koordinat generator.
8. Angka dari lingkungan pembanding tidak otomatis menjadi hasil resmi. Pemindahan dan pengukuran ulang tetap mengikuti aturan pelaksanaan yang sudah ada.

T3a tidak bergantung pada penambahan median, perubahan narasi, atau format laporan. Setelah izin implementasi diberikan, kartu itu dapat berjalan dengan kontrak data saat ini. Perubahan kriteria T5, Q4, dan dashboard harus disepakati sebelum kartu tersebut dinyatakan selesai.

## 4. Pemetaan lifecycle dan ukuran keberhasilan

Tabel ini adalah pemetaan usulan untuk memenuhi S08. Tidak menambah sembilan modul aplikasi baru.

| Tahap | Pekerjaan yang terkait | Bukti yang harus dirujuk |
|---|---|---|
| Evaluasi kasus bisnis | Peneliti menelusuri revisi katalog, pengguna dashboard membaca ringkasan | Masalah, pengguna, batas penggunaan, dan ukuran keberhasilan yang ditetapkan sebelum hasil |
| Identifikasi data | NASA GLC, profil dan cakupan data | Sumber dataset, checksum, profil kolom, keterbatasan pelaporan |
| Akuisisi dan penyaringan | Data mentah dan penetapan lingkup | Jejak unduhan atau sumber, berkas raw, aturan baris yang dipakai |
| Ekstraksi | Pembacaan CSV dan multiline | Konfigurasi parser, skema, pemeriksaan record |
| Validasi dan pembersihan | T1 dan revisi yang relevan | Uji gagal, nilai kosong, asal aturan revisi |
| Agregasi dan representasi | T5 | Skema agregat, versi data, pemeriksa independen |
| Analisis | A1 sampai B4 dan benchmark | Hasil, metode, interpretasi, keterbatasan |
| Visualisasi | D1 sampai D5 dan grafik statis | Tangkapan layar, filter aktif, kesamaan angka dengan agregat |
| Pemanfaatan hasil | Pemilihan storage dan penelusuran perubahan data | Contoh keputusan pengguna dan batas kesimpulannya |

Ukuran keberhasilan wajib dibedakan dari klaim manfaat yang belum diuji:

- Ketepatan hasil diukur dengan pemeriksa independen dan kesetaraan hasil antar-storage.
- Perubahan versi dinilai dari jejak revisi serta selisih agregat, bukan klaim bahwa seluruh revisi adalah kebenaran baru.
- Kinerja dinilai dengan H1 sampai H5 yang sudah disahkan, bukan angka target baru.
- Kegunaan dashboard ditunjukkan lewat skenario pengguna. Jangan mengklaim penghematan waktu pengguna tanpa pengujian pengguna.

Analisis 5V perlu menyebut bahwa sumber asli berupa katalog statis. Volume sintetis S2 sampai S4 menguji beban storage. Data tersebut bukan tambahan kejadian longsor nyata. Kecepatan respons dashboard juga tidak membuktikan adanya aliran kejadian realtime.

## 5. Kartu penyesuaian

Semua nama berkas keluaran baru di bawah adalah usulan. Perintah implementasi yang belum tersedia tidak dituliskan seolah-olah sudah bisa dijalankan. Kolom uji gagal berisi rancangan uji yang harus diwujudkan bersama kartu terkait.

### P01. Sinkronisasi keputusan dan jadwal

Pemilik: Project Lead. Prasyarat keputusan dipenuhi oleh D33. Target: sebelum T5 dan Q4 diimplementasikan. Sinkronisasi repo dikerjakan sekarang, sinkronisasi eksternal ditunda sesuai D33.

- Saat penundaan eksternal dicabut, baca ulang sumber GDocs terkini dan catat perbedaan dengan repo sebelum menyunting.
- Catat keputusan berikutnya yang tersedia setelah D32. Jangan menetapkan nomor bila sudah dipakai saat eksekusi.
- Sesuaikan `docs/rencana-implementasi-uas.md` bagian 3, 6, 8, 10, 11, dan 13 serta `docs/pekerjaan-uas.md`.
- Sesuaikan tab Rencana dan Progres UAS setelah penyuntingan eksternal diizinkan. Catatan pelaksanaan lokal tetap hanya di dokumen lokal yang sesuai.

Kriteria terima:

1. Tenggat dokumentasi 30 November tercantum bersama sumbernya.
2. Target usulan dan jadwal resmi dibedakan.
3. X01 sampai X05 dicatat tanpa menghilangkan salah satu sumber.
4. Tidak ada perubahan S1 sampai S4, ambang hipotesis, atau kontrak data tanpa keputusan tersendiri.

Pemeriksaan: baca diff dokumen dan cari `30 November`, `10 halaman`, `10 menit`, `lifecycle`, serta `Tugas 4` dengan `rg -n`.

Uji gagal: jadwal yang hanya menyebut laporan final Desember tanpa paket 30 November harus dinilai belum sesuai.

### P02. Bukti pemrosesan paralel

Pemilik: Storage Engineer B dan Performance Analyst. Prasyarat: T3b atau T3c. Dikerjakan bersama T5 dan Q4.

- Simpan rencana fisik melalui `df.explain(mode="formatted")` untuk agregasi representatif.
- Catat `sparkContext.master`, `defaultParallelism`, partisi input, konfigurasi shuffle, dan keadaan adaptive execution yang benar-benar dipakai.
- Simpan bukti stage dan task dari Spark UI atau event log. Eksekusi harus selesai agar ada bukti pekerjaan nyata, bukan rencana saja.
- Jelaskan scan, proyeksi atau filter, agregasi parsial, shuffle bila ada, dan agregasi akhir sesuai rencana aktual.
- Jangan menyamakan jumlah folder partisi tahun dengan jumlah task yang berjalan bersamaan.
- Pencetakan rencana dan pengambilan gambar dilakukan di luar rentang waktu benchmark. Jika pencatatan event diaktifkan selama benchmark, konfigurasinya konsisten dan dicatat.

Keluaran usulan: `docs/bukti/uas/pemrosesan_spark.log` dan bukti visual pada `docs/bukti/uas/pemrosesan/`.

Kriteria terima:

1. Bukti mencantumkan komit, skenario, versi data, konfigurasi efektif, dan hasil agregasi.
2. Sedikitnya satu agregasi yang dijalankan memperlihatkan pembagian pekerjaan dan penggabungan hasil.
3. Kesimpulan menyebut testbed satu host dengan Spark lokal, tidak mengaku menguji komputasi antarmesin.
4. Jika task tidak berjalan paralel, catat penyebabnya. Jangan merekayasa tangkapan layar atau menyatakan lulus tanpa bukti.

Uji gagal: rencana `explain` tanpa action atau bukti eksekusi tidak cukup untuk memenuhi kriteria 2.

### P03. Interpretasi analitik dan batas kesimpulan

Pemilik: Performance Analyst, Data Collection Engineer, dan Storage Engineer B sesuai A1 sampai B4. Prasyarat: T5 dan pemeriksaan agregat.

Keluaran baru yang diusulkan: `docs/analisis-uas.md`, satu entri untuk tiap A1 sampai B4.

Kriteria terima tiap entri:

1. Memuat pertanyaan, kolom, versi, filter, jumlah observasi, dan sumber angka.
2. Memuat grafik atau tabel, interpretasi, keterbatasan, dan penggunaan hasil.
3. Memakai baris asli untuk analisis kejadian. Salinan sintetis hanya untuk pengujian beban.
4. A1 dan B2 membedakan perubahan katalog dari perubahan kejadian nyata.
5. B1 memakai penyebut korban terisi, membedakan nol dan kosong, serta menampilkan jumlah kosong.
6. B3 membedakan inferensi R1 dan revisi simulasi R3 sampai R5 dari koreksi faktual sumber.
7. Tidak menyebut hubungan statistik sebagai sebab-akibat atau perbandingan versi sebagai A/B testing pengguna.

Uji gagal: contoh narasi yang menganggap jumlah record S4 sebagai jumlah kejadian nyata harus ditolak, meskipun hitungan agregatnya benar.

Tambahan median atau distribusi korban serta scatter plot ditunda sesuai rekomendasi UJ07 yang disahkan D33. Setelah uji inti dan analitik berjalan, penambahan kontraknya ditetapkan tersendiri. Median kelompok tidak boleh digabung dengan merata-ratakan median. Rata-rata gabungan dihitung dari total nilai dan total observasi terisi. Jangan menambah kolom diam-diam ke kontrak results.

### P04. Dashboard yang menunjukkan cakupan dan versi

Pemilik: Storage Engineer A dan Performance Analyst. Prasyarat: T5, T6, T7. Dikerjakan bersama D1 sampai D5.

- Nama halaman D3 ditetapkan `Pola dan keterkaitan` oleh D33, menggantikan nama lama `Pola dan penyebab`.
- Tampilkan versi data, filter aktif, jumlah observasi, dan keterangan baris asli.
- Terapkan gambaran umum, filter, lalu detail kejadian. Grafik statis memakai agregat yang sama.
- Hasil kosong harus dibedakan dari nilai nol. Jangan menyajikan angka versi lama dengan label versi baru.

Kriteria terima:

1. Angka pada kombinasi filter yang diuji cocok dengan tabel agregat.
2. Perubahan v0 ke v5 mengubah label dan sumber data secara konsisten.
3. Teks menjelaskan bahwa dashboard menyajikan hasil batch, bukan pemantauan kejadian langsung.
4. Batas inferensi dan revisi simulasi terlihat pada halaman versi data.

Uji gagal: ubah fixture label menjadi v5 tetapi isinya tetap v0. Pemeriksaan konsistensi harus mendeteksinya sebelum bukti diterima.

### P05. Lifecycle, pemanfaatan, dan tata kelola

Pemilik: Project Lead dan Data Collection Engineer. Prasyarat: sumber dataset dan hasil P03. Keluaran masuk laporan, tanpa menambah layanan baru.

Kriteria terima:

1. Semua baris bagian 4 memiliki rujukan ke berkas atau hasil nyata. Tahap belum dikerjakan ditandai demikian.
2. Analisis 5V membedakan data asli, data sintetis, dan sifat layanan dashboard.
3. Sumber dan ketentuan penggunaan dataset dirujuk. Hal yang belum diverifikasi tidak disebut sudah berizin.
4. Jejak raw, bersih, revisi, dan sintetis dapat ditelusuri.
5. Risiko ketelitian koordinat, bias pelaporan, inferensi negara, dan revisi simulasi dijelaskan.
6. Redis database terpisah tidak disebut sebagai kontrol keamanan pengguna. Akses port dan batas penggunaan demo didokumentasikan.
7. Hasil tidak diklaim sebagai sistem peringatan dini atau bukti ketahanan klaster produksi.

Uji gagal: hilangnya tahap pemanfaatan atau klaim keamanan yang hanya berdasar nomor database membuat pemeriksaan belum memenuhi syarat.

### P06. Paket dokumentasi dan presentasi

Pemilik: Project Lead, dengan kontribusi hasil dari seluruh peran. Prasyarat: hasil yang sudah tervalidasi dan daftar keterbatasan.

Keluaran usulan:

- Laporan utama maksimal 10 halaman yang dapat dipahami tanpa membuka lampiran. Untuk persiapan konservatif, hitung cover dalam batas tersebut sampai aturan berbeda diketahui.
- Paket bukti terpisah berupa indeks log, results, README reproduksi, dan dokumentasi rinci.
- Presentasi inti 10 menit termasuk potongan video. Tambahan 5 menit disimpan terpisah dan hanya dipakai bila alokasi membolehkan.
- Manifest versi pengumpulan yang menyebut komit sumber, tanggal, berkas yang dikumpulkan, dan pekerjaan belum selesai. Manifest bukan tag `uas-final`.

Struktur laporan mengikuti enam pokok S08: kasus dan ukuran keberhasilan, data dan 5V, penyimpanan, pemrosesan, analisis dan visualisasi, pemanfaatan dan risiko. Bukti instalasi dan konfigurasi diringkas serta ditautkan ke dokumentasi rinci agar tuntutan brief sebelumnya tetap dapat ditelusuri.

Kriteria terima:

1. Semua angka memiliki sumber hasil dan metode yang sesuai.
2. Jumlah halaman diperiksa setelah ekspor PDF, bukan diperkirakan dari editor.
3. Durasi presentasi diukur dari latihan utuh, termasuk video dan perpindahan pembicara.
4. Video menampilkan versi implementasi yang dilaporkan. Video UTS lama diberi konteks bila masih dipakai.
5. Paket siap 30 November meskipun statusnya masih memuat keterbatasan.
6. Bukti perbaikan setelah pengumpulan disimpan sebagai revisi, tidak mengganti diam-diam paket yang telah dikumpulkan.

Uji gagal: angka tanpa sumber atau video versi lama yang diklaim sebagai hasil UAS terbaru membuat pemeriksaan paket gagal.

### P07. Penutupan dan pemeriksa

Pemilik: Project Lead dan Performance Analyst. Dikerjakan bersama V dan H.

Tambahkan pemeriksaan baru tanpa mengganti arti C01 sampai C99. Gunakan kode terpisah, misalnya DOC01 sampai DOC06, setelah disahkan. Pemeriksaan angka dan keberadaan berkas dapat diotomatisasi. Ketepatan interpretasi, keterbacaan grafik, dan penyampaian tetap memerlukan tinjauan manusia.

Kriteria terima:

1. Pemeriksa membedakan paket siap dikumpulkan dari implementasi UAS selesai.
2. Semua kriteria penutupan lama tetap diperiksa.
3. Bagian yang belum selesai menghasilkan status eksplisit, bukan lulus karena tenggat sudah dekat.
4. `uas-final` hanya mengikuti syarat penutupan yang telah disahkan dan otorisasi Git, bukan dibuat otomatis pada 30 November.

Uji gagal: paket laporan lengkap dengan satu uji inti tanpa hasil tidak boleh membuat status implementasi UAS menjadi selesai.

## 6. Jadwal internal D33 dan titik pemeriksaan

Jadwal ini berangkat dari keadaan 20 November, T0 sampai T2 sudah selesai menurut bukti tersimpan. Jadwal internal disetujui melalui D33. Jika target tidak tercapai, catat keterlambatan dan hasil yang tersedia. Jangan menghapus riwayat tanggal rencana lama.

| Tanggal | Prioritas implementasi | Penyesuaian dokumentasi | Syarat pemeriksaan |
|---|---|---|---|
| 20 sampai 22 November | T3a, T3b, T3c, M1, kelayakan Redis S4, agregat v0 dan kerangka dashboard | P01, kerangka P02 dan P05 | S4 dicoba dan hasil atau kegagalannya tersimpan, jalur data v0 tersedia |
| 23 sampai 25 November | T4a sampai T4c, revisi v0 sampai v5 dan pekerjaan V | Mulai P03 dari hasil yang tersedia | Revisi dapat ditelusuri, kesalahan diperbaiki sebelum melanjutkan |
| 26 sampai 27 November | T5 v5, T6, query inti, analitik dan dashboard | P02 sampai P05 dilengkapi | Hasil inti diinventaris, tidak menunggu seluruh cadangan |
| 28 November | Perbaikan penghalang pada uji inti dan H berdasarkan hasil tersedia | P06, pembekuan kandidat paket | Setiap klaim punya bukti, kekurangan tertulis |
| 29 November | Reproduksi terarah dan pemeriksaan P07 | Render laporan, latihan presentasi, verifikasi video | Paket dapat dibuka dan dibaca, durasi terukur |
| 30 November | Hindari perubahan besar sebelum pengumpulan | Kumpulkan dokumentasi sesuai kanal resmi | Simpan manifest versi yang dikumpulkan |
| Setelah pengumpulan | Perbaikan atau cadangan G1, P1, K1 jika masih ada waktu | Catatan revisi dan tindak lanjut presentasi | Tidak mengubah hasil lama tanpa jejak |

Jika pada 27 November uji inti belum selesai, tulis daftar yang belum terbukti dan prioritaskan alur hasil yang dapat dijelaskan utuh. Pengurangan matriks resmi, skenario, atau syarat penerimaan tetap membutuhkan keputusan. Deadline tidak menjadi alasan membuat angka perkiraan terlihat seperti hasil pengujian.

## 7. Dampak per kartu yang sudah ada

| Kartu | Dampak |
|---|---|
| T0 sampai T2 | Tetap diterima sesuai bukti yang ada. Tidak diulang hanya karena materi baru |
| T3a sampai T3c | Kontrak data tetap, perkuat jejak input dan hasil untuk lifecycle |
| T4a sampai T4c | Pertahankan aturan revisi, tambahkan penjelasan inferensi dan simulasi pada laporan |
| T5 dan Q4 | Tambahkan bukti pemrosesan P02, interpretasi P03, tanpa mengubah pengukuran diam-diam |
| T6 dan T7 | Sumber dan versi dashboard harus dapat ditelusuri |
| A1 sampai B4 | Tambahkan kriteria interpretasi, cakupan, penyebut, dan batas kesimpulan |
| D1 sampai D5 | Terapkan P04, nama Pola dan keterkaitan sudah disahkan D33 |
| L1, Q1 sampai Q6, U1, M1 | Matriks tetap. Angka hanya diambil dari pengujian yang valid |
| G1, P1, K1 | Tetap cadangan, tidak menghambat paket dokumentasi 30 November |
| H dan V | Pisahkan status hasil, paket pengumpulan, dan penutupan implementasi |

## 8. Batas penjelasan konsep

- CAP dibahas sebagai konsep dan batas rancangan. Testbed ini belum menguji partisi jaringan antarreplika.
- Keberadaan transaction log dan time travel tidak cukup untuk mengklaim semua sifat ACID telah diuji.
- HDFS, Parquet, Delta, dan Redis dijelaskan menurut perannya, bukan sebagai empat teknologi yang wajib sama perilakunya.
- Spark lokal tidak disebut klaster komputasi antarmesin. Penambahan DataNode tidak otomatis menambah worker Spark.
- Respons dashboard interaktif tidak disamakan dengan ingest streaming, ESP, CEP, Lambda, atau Kappa.
- Pemilihan batch dijelaskan dari katalog statis dan kebutuhan pengolahan ulang yang dapat ditelusuri.
- Contoh teknik dalam materi tidak semuanya menjadi komponen wajib proyek.

Tugas 3 pada Materi 10 dan Tugas 4 pada Materi 12 dicatat terpisah dari kartu implementasi. Status pemberian, pengumpulan, dan penilaiannya diperiksa melalui pengumuman kelas. Tidak ada perubahan proyek menjadi ML hanya berdasarkan daftar latihan tersebut.

## 9. Sasaran pelaksanaan D33

| Sasaran | Perubahan yang direncanakan |
|---|---|
| `docs/keputusan.md` | Keputusan penyesuaian baru, rujukan S01 dan S08, batas ketidakpastian |
| `docs/rencana-implementasi-uas.md` | Tambahan penerimaan T5, Q4, analitik, dashboard, H, V, jadwal dan daftar penutupan |
| `docs/pekerjaan-uas.md` | Ringkasan lingkup tetap dan target dokumentasi terbaru |
| Tab Rencana dan Progres UAS | Sinkronisasi jadwal dan kriteria setelah pembacaan ulang serta izin penyuntingan |
| Laporan dan deck | Format versi pengumpulan, lifecycle, bukti, interpretasi, dan keterbatasan |
| `analitik/`, `dashboard/`, `benchmark/` | Perubahan hanya saat kartu terkait dikerjakan dan kontrak tambahannya disetujui |

Project Lead mengizinkan pelaksanaan penyesuaian repo setelah dokumen ini dibuat. GDocs dan slide ditunda. Pekerjaan dengan prasyarat T3 dan seterusnya dilaksanakan bersama kartu tersebut, bukan dinyatakan lulus lewat penulisan rencana. Tidak ada commit, push, tag, penghentian layanan, atau pengujian storage dalam sinkronisasi dokumentasi D33.

## 10. Risiko pelaksanaan

| Risiko | Tindakan |
|---|---|
| Waktu terlalu banyak habis untuk benchmark | Kerjakan analitik, dashboard, dan laporan sejajar. Cadangan tetap di belakang uji inti |
| Menambah fitur statistik memperbesar kontrak | Median, distribusi tambahan, dan scatter plot ditunda sesuai UJ07 yang disahkan |
| Pengumpulan lebih awal dari finalisasi lama | Bekukan paket pada 29 November, dengan status aktual dan jejak revisi |
| Bukti paralelisme memengaruhi waktu ukur | Ambil rencana dan gambar di luar interval ukur. Konfigurasi pencatatan harus konsisten |
| Laporan ringkas kehilangan jejak bukti | Pertahankan indeks sumber dan paket dokumentasi rinci terpisah |
| Klaim hasil melewati kemampuan data | Periksa narasi P03 dan P05, terutama kausalitas, data sintetis, dan inferensi negara |
| Ketentuan kelas berubah | Simpan sumber dan tanggal perubahan, revisi rencana tanpa menghapus riwayat |

## 11. Daftar periksa penyesuaian

- [x] UJ01 sampai UJ08 sudah dicatat sebagai D33 sesuai rekomendasinya.
- [x] Jadwal repo memakai target dokumentasi 30 November. Tab UAS ditunda sesuai instruksi Project Lead.
- [x] X01 sampai X05 tetap terlihat bersama status penyelesaiannya.
- [x] T0 sampai T2 tidak dinyatakan diuji ulang tanpa eksekusi baru.
- [ ] Bukti Spark menjelaskan mode, partisi, stage, task, dan hasil aktual.
- [x] Sembilan tahap lifecycle terpetakan ke bukti atau status belum selesai pada `docs/lifecycle-uas.md`.
- [x] Analisis 5V membedakan sumber asli dan pembesaran sintetis pada dokumen yang sama.
- [ ] A1 sampai B4 memiliki interpretasi dan batas kesimpulan.
- [ ] Dashboard menunjukkan versi, filter, cakupan, dan batas penggunaan.
- [ ] Laporan utama telah diperiksa halaman dan keterbacaannya setelah render.
- [ ] Presentasi inti telah diukur bersama pemutaran video.
- [ ] Manifest mencatat versi paket yang dikumpulkan.
- [x] Kontrak membedakan status paket pengumpulan dari penutupan implementasi. Pembuktian pemeriksa menunggu kartu V.

## 12. Usulan dan rekomendasi yang disahkan D33

Seluruh rekomendasi pada tabel diterima Project Lead pada 20 November 2026. Khusus UJ07, keputusan yang diterima adalah menunda penambahan fitur sampai prasyaratnya tersedia. Tidak ada perubahan skema statistik melalui persetujuan ini.

| ID | Usulan | Rekomendasi |
|---|---|---|
| UJ01 | Target dokumentasi 30 November dengan pembekuan kandidat 28 November dan pemeriksaan 29 November | Setujui sebagai jadwal kerja, tanggal presentasi tetap mengikuti PJ |
| UJ02 | Inti presentasi 10 menit termasuk video dan laporan utama maksimal 10 halaman | Setujui sebagai persiapan konservatif, bukan penyelesaian pertentangan aturan kelas |
| UJ03 | Pemetaan lifecycle, 5V, pemanfaatan, dan tata kelola menjadi kriteria dokumentasi | Setujui |
| UJ04 | Bukti pemrosesan Spark pada T5 atau Q4 | Setujui tanpa mengganti topologi atau matriks benchmark |
| UJ05 | Interpretasi analitik dan informasi cakupan dashboard sebagai kriteria terima | Setujui |
| UJ06 | Nama D3 menjadi Pola dan keterkaitan | Setujui agar judul sesuai kemampuan analisis |
| UJ07 | Median atau distribusi korban serta scatter plot tambahan | Tunda sampai uji inti dan analitik yang disahkan berjalan, kecuali Project Lead memilih memasukkannya |
| UJ08 | Tugas ML pada Materi 12 dipantau sebagai tugas kuliah tersendiri | Setujui pemisahannya, jangan menyatakan status pengumpulan yang belum diketahui |

Dokumen ini melengkapi D28 sampai D32 melalui D33. Tidak ada perubahan skema agregat. Spesifikasi DOC01 sampai DOC06 diterapkan pada rencana implementasi bagian 8.1 dan implementasi pemeriksanya tetap bagian kartu V.

## 13. Status penerapan repo pada 20 November 2026

| Kartu | Yang sudah diterapkan | Yang masih terbuka |
|---|---|---|
| P01 | D33, rencana implementasi, ringkasan pekerjaan, jadwal, pertentangan dan indeks dokumen disinkronkan | GDocs dan slide ditunda secara eksplisit |
| P02 | Kontrak bukti Spark masuk T5, Q4 dan DOC02 | Eksekusi menunggu T3b atau T3c. Tidak ada log Spark baru yang dibuat |
| P03 | Kriteria interpretasi tiap kode dan `docs/analisis-uas.md` tersedia | Hasil, grafik, interpretasi dan tinjauan menunggu T5 |
| P04 | Nama D3 serta kriteria versi, filter dan cakupan disahkan dalam rencana | Dashboard dan uji fixture menunggu T5, T6, T7 |
| P05 | `docs/lifecycle-uas.md` memetakan sembilan tahap, 5V, pemanfaatan, sumber, batas keamanan | Demonstrasi hasil dan verifikasi ketentuan penggunaan dataset belum lengkap |
| P06 | `docs/paket-pengumpulan-uas.md` menetapkan struktur, manifest dan dua status | PDF, video, durasi latihan dan manifest aktual belum tersedia. Media eksternal ditunda |
| P07 | Spesifikasi DOC01 sampai DOC06 dan pemisahan status masuk kartu V dan H | Implementasi serta uji pemeriksa menunggu kartu V. C01 yang sudah ada tidak diubah |

Verifikasi sinkronisasi repo dicatat di `docs/bukti/uas/penyesuaian_d33.log`. Log itu hanya bukti pemeriksaan dokumen, bukan bukti hasil analitik, dashboard, paralelisme, atau penyelesaian UAS.
