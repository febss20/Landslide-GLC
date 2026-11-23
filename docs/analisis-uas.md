# Catatan analisis UAS

Dasar: D28, D30, D33, kartu T5, dan kartu A1 sampai B4. Pembaruan ini diisi dari hasil aktual agregasi v0 dan v5 pada baris asli S1 (`is_synthetic = false`) yang dihasilkan `analitik/agregat.py` dan diverifikasi `analitik/cek_agregat.py --versi semua` pada 21 November 2026 (komit dasar `a3cd020`, seluruh 10 tabel v0 cocok hitungan independen CSV mentah dan seluruh 10 tabel v5 Delta cocok dengan Parquet S1 v5).

Salinan sintetis S2 sampai S4 hanya digunakan untuk uji beban storage dan tidak pernah masuk ke hitungan kejadian nyata pada A1 sampai B4. Grafik statis dibaca dari `results/analitik/grafik/a1.png` sampai `b4.png` yang dibentuk langsung dari `results/analitik/*.csv`.

## A1. Tren kejadian tercatat dan korban

- Pertanyaan: perubahan jumlah kejadian tercatat dan korban jiwa menurut tahun serta kategori longsor pada katalog.
- Metode dan filter: agregasi `groupBy(tahun, kategori)` dengan `count` dan `sum(fatality_count)` pada baris asli S1 (`is_synthetic = false`), versi `v0` dan `v5`.
- Sumber hasil: `results/analitik/a1.csv`, `results/analitik/grafik/a1.png`, `docs/bukti/uas/T5_v5.log`, dan `docs/bukti/uas/T5_cek_semua.log`.
- Cakupan dan observasi: `11.033` kejadian pada `21` tahun (`1988` sampai `2017`) dan `112` kelompok `(tahun, kategori)` pada kedua versi. Jumlah kejadian per tahun identik antara `v0` dan `v5` karena tidak ada putaran revisi yang menambah, menghapus, atau mengubah tanggal baris. Total korban tercatat `31.061` pada `v0` dan `31.551` pada `v5` (kenaikan `490` murni berasal dari revisi simulasi R4). Puncak jumlah kejadian berada pada `2010` (`1.536` kejadian, korban `5.328` di `v0` dan `5.408` di `v5`), sedangkan puncak total korban berada pada `2013` (`1.132` kejadian, korban `6.361` di `v0` dan `6.397` di `v5`, dipengaruhi kejadian Kedarnath `event_id=4924`).
- Interpretasi: pencatatan katalog sangat kecil sebelum `2007` (`45` kejadian pada `1988` sampai `2006`) lalu melonjak mulai `2007` (`412` kejadian) hingga memuncak pada `2010` (`1.536`) dan bertahan di atas `1.000` kejadian per tahun pada `2013` sampai `2017`. Pola ini sejajar dengan pertumbuhan cakupan sumber pelaporan pada B2.
- Keterbatasan dan batas kesimpulan: lonjakan jumlah kejadian tercatat mencerminkan perubahan cakupan pencatatan katalog NASA GLC, bukan bukti langsung kenaikan frekuensi longsor fisik di dunia. Selisih korban `v5` terhadap `v0` adalah dampak simulasi R4, bukan koreksi resmi korban bencana.
- Pemanfaatan hasil: membantu peneliti memilih rentang tahun yang cukup padat (`2007` sampai `2017`) saat menelaah katalog serta memisahkan analisis tren pencatatan dari klaim tren bahaya fisik.

## A2. Sebaran bulanan

- Pertanyaan: sebaran jumlah kejadian tercatat menurut bulan kalender secara global dan per kode negara.
- Metode dan filter: agregasi `groupBy(bulan, kode)` dengan `count` pada baris asli S1 (`is_synthetic = false`), versi `v0` dan `v5`.
- Sumber hasil: `results/analitik/a2.csv`, `results/analitik/grafik/a2.png`, `docs/bukti/uas/T5_cek_semua.log`.
- Cakupan dan observasi: `11.033` kejadian pada kedua versi, mencakup `754` pasangan `(bulan, kode)` di `v0` dan `787` pasangan di `v5` (penambahan `33` pasangan berasal dari pengisian kode negara oleh R1). Total per bulan identik antara `v0` dan `v5`: tiga bulan terbanyak adalah Juli (`1.294`), Agustus (`1.149`), dan Juni (`988`), sedangkan tiga bulan paling sedikit adalah November (`643`), Oktober (`736`), dan Mei (`796`).
- Interpretasi: pada skala agregat katalog, kejadian tercatat memusat pada pertengahan tahun (Juni sampai Agustus), yang banyak dipengaruhi negara belahan utara dan kawasan monsun Asia yang dominan di katalog (seperti `US`, `IN`, `NP`, `CN`, dan `PH`).
- Keterbatasan dan batas kesimpulan: pola musiman hanya berlaku pada data yang tercatat di katalog dan mencerminkan komposisi geografis pelaporan, bukan prakiraan bulan terjadinya longsor di masa depan.
- Pemanfaatan hasil: membantu peneliti memilih jendela bulan prioritas untuk penelaahan arsip laporan menurut wilayah.

## A3. Ringkasan negara

- Pertanyaan: distribusi jumlah kejadian tercatat dan total korban per kode negara beserta perubahan peringkat sesudah inferensi negara R1.
- Metode dan filter: agregasi `groupBy(kode, negara)` dengan `count` dan `sum(fatality_count)` pada baris asli S1 (`is_synthetic = false`), dengan nama negara diambil dari nilai terbanyak per kode (menghindari duplikasi nama kode `CZ`) dan kode kosong diberi label `XX` (`Tanpa negara`).
- Sumber hasil: `results/analitik/a3.csv`, `results/analitik/grafik/a3.png`, `docs/bukti/uas/T5_cek_semua.log`.
- Cakupan dan observasi: `141` kelompok kode negara (`140` kode dan `XX`) dari `11.033` kejadian pada `v0` dan `v5`.
  - Versi `v0`: `XX` berjumlah `1.562` kejadian (`2.183` korban). Enam kode teratas berdasarkan jumlah kejadian adalah `US` (`2.992` kejadian, `96` korban), `IN` (`1.265`, `7.069`), `PH` (`675`, `1.847`), `NP` (`481`, `1.473`), `CN` (`426`, `4.945`), dan `ID` (`355`, `1.697`). Lima kode teratas berdasarkan korban adalah `IN` (`7.069`), `CN` (`4.945`), `AF` (`2.294` dari `15` kejadian), `PH` (`1.847`), dan `BR` (`1.743`).
  - Versi `v5`: `XX` turun menjadi `54` kejadian (`234` korban) setelah R1 mengisi `1.508` baris. Enam kode teratas berdasarkan jumlah kejadian adalah `US` (`3.605` kejadian, `279` korban), `IN` (`1.500`, `7.317`), `PH` (`728`, `1.887`), `NP` (`548`, `1.554`), `CN` (`458`, `5.114`), dan `ID` (`410`, `1.815`). Lima kode teratas berdasarkan korban adalah `IN` (`7.317`), `CN` (`5.114`), `AF` (`2.295`), `PH` (`1.887`), dan `ID` (`1.815`).
- Interpretasi: peringkat jumlah kejadian sangat berbeda dari peringkat jumlah korban. Amerika Serikat mencatat kejadian terbanyak (`27,1%` di `v0` dan `32,7%` di `v5`) tetapi korbannya relatif rendah (`96` di `v0`), sedangkan India, Tiongkok, Afghanistan, Filipina, dan Indonesia mencatat beban korban jauh lebih tinggi per kejadian.
- Keterbatasan dan batas kesimpulan: peringkat jumlah kejadian bukan peringkat risiko longsor karena tidak dinormalisasi terhadap luas wilayah, populasi, atau kepadatan pelaporan media berbahasa Inggris. Tambahan kejadian per negara pada `v5` berasal dari inferensi jarak 100 km R1 sehingga tetap mengandung ketidakpastian batas wilayah.
- Pemanfaatan hasil: mendukung audit kelengkapan label negara dan pemetaan ketimpangan cakupan pelaporan antarnegara.

## A4. Kejadian dengan korban terbanyak

- Pertanyaan: sepuluh kejadian dengan jumlah korban tercatat tertinggi secara global dan per negara.
- Metode dan filter: penyaringan baris `fatality_count IS NOT NULL` pada baris asli S1 (`is_synthetic = false`), diurutkan berdasarkan `fatality_count` turun lalu `cast(event_id as string)` turun sesuai aturan seri baku bagian 2.5, dibatasi 10 baris per lingkup.
- Sumber hasil: `results/analitik/a4.csv`, `results/analitik/grafik/a4.png`, `docs/bukti/uas/T5_cek_semua.log`.
- Cakupan dan observasi: `836` baris di `v0` (dari `9.648` kejadian berkorban terisi, `1.385` baris kosong tidak masuk peringkat) dan `867` baris di `v5` (dari `9.710` baris berkorban terisi sesudah R4 mengubah sebagian null menjadi `0`, `1.323` tetap kosong).
  - Sepuluh teratas global `v0`: `4924` (`IN`, `5.000`), `6009` (`AF`, `2.100`), `2218` (`CN`, `1.765`), `1078` (`TW`, `491`), `4652` (`PH`, `430`), `2989` (`BR`, `424`), `1538` (`UG`, `388`), `2990` (`BR`, `378`), `10790` (`XX`, `329`), dan `10029` (`XX`, `312`). Untuk Indonesia (`ID`), tiga teratas adalah `6437` (`240`), `2542` (`145`), dan `6503` (`108`).
  - Sepuluh teratas global `v5`: urutan `event_id` tetap sama, tetapi `4924` naik menjadi `5.001` (terkena simulasi R4), `10790` terisi kode `CO` dengan korban `330` (terkena R1 dan R4), dan `10029` terisi kode `SL` dengan korban `312` (terkena R1).
- Interpretasi: beban korban global sangat terpusat pada segelintir kejadian ekstrem. Tiga kejadian teratas (`4924`, `6009`, `2218`) menyumbang `8.865` korban atau `28,5%` dari total korban `v0`.
- Keterbatasan dan batas kesimpulan: angka `5.001` pada `event_id=4924` dan `330` pada `event_id=10790` di `v5` merupakan hasil simulasi R4 dan dilarang dikutip sebagai koreksi faktual katalog NASA GLC. Baris dengan korban kosong tidak pernah dianggap nol pada `v0`.
- Pemanfaatan hasil: membantu peneliti menelusuri kejadian ekstrem dan memverifikasi dampak revisi per baris terhadap daftar puncak.

## A5. Komposisi pemicu dan ukuran

- Pertanyaan: komposisi kategori `landslide_trigger` dan `landslide_size` pada katalog beserta dampak revisi simulasi R5.
- Metode dan filter: agregasi `groupBy(pemicu, ukuran)` dengan `count` pada baris asli S1 (`is_synthetic = false`), nilai null dipetakan sebagai `kosong` dan tetap dipertahankan.
- Sumber hasil: `results/analitik/a5.csv`, `results/analitik/grafik/a5.png`, `docs/bukti/uas/T5_cek_semua.log`.
- Cakupan dan observasi: `11.033` kejadian pada `81` kombinasi `(pemicu, ukuran)` di `v0` dan `v5`.
  - Versi `v0` pemicu teratas: `downpour` (`4.680`), `rain` (`2.592`), `unknown` (`1.691`), `continuous_rain` (`748`), `tropical_cyclone` (`561`), `snowfall_snowmelt` (`135`), dan `kosong` (`23`). Ukuran: `medium` (`6.551`), `small` (`2.767`), `unknown` (`851`), `large` (`750`), `very_large` (`102`), `kosong` (`9`), dan `catastrophic` (`3`).
  - Versi `v5` (berubah hanya pada `1.103` baris R5): `downpour` (`4.171`), `rain` (`2.514`), `unknown` (`2.482`, naik `791`), `continuous_rain` (`684`), `tropical_cyclone` (`509`), `snowfall_snowmelt` (`116`), dan `kosong` (`22`). Ukuran `unknown` naik dari `851` menjadi `1.808` sedangkan `medium` turun menjadi `5.948`.
- Interpretasi: pemicu berbasis curah hujan (`downpour`, `rain`, `continuous_rain`, `tropical_cyclone`) mendominasi mayoritas kejadian tercatat pada `v0` (`8.581` kejadian atau `77,8%`), dan ukuran `medium` serta `small` menyumbang `84,5%` catatan.
- Keterbatasan dan batas kesimpulan: label pemicu berasal dari berita atau laporan sekunder di katalog, bukan pembuktian kausal geoteknik dari eksperimen ini. Lonjakan kategori `unknown` di `v5` adalah efek simulasi R5.
- Pemanfaatan hasil: membantu mengelompokkan katalog menurut jenis pemicu dan skala kejadian yang dilaporkan serta menilai proporsi catatan yang tidak terklasifikasi (`unknown` dan `kosong`).

## B1. Korban menurut pemicu dan kategori

- Pertanyaan: keterkaitan antara kelompok pemicu dan kategori longsor dengan jumlah korban tercatat serta proporsi kejadian berkorban lebih dari nol.
- Metode dan filter: pada baris asli S1 (`is_synthetic = false`), dihitung per `(pemicu, kategori)` jumlah baris berkorban terisi (`terisi`), `total_korban`, `rata_korban = total_korban / terisi`, dan `proporsi_berkorban = berkorban / terisi`. Penyebut adalah baris dengan `fatality_count IS NOT NULL` pada kelompok yang sama. Jika `terisi = 0`, `rata_korban` dan `proporsi_berkorban` dibiarkan kosong (tidak ditulis nol).
- Sumber hasil: `results/analitik/b1.csv`, `results/analitik/kubus.csv`, `results/analitik/grafik/b1.png`, `docs/bukti/uas/T5_cek_semua.log`.
- Cakupan dan observasi:
  - Versi `v0` (`124` kelompok, `2` kelompok berpenyebut nol): dari `11.033` kejadian, sebanyak `9.648` memiliki korban terisi (`2.442` bernilai lebih dari nol dan `7.206` bernilai nol) dan `1.385` kosong (`12,6%`). Total korban `31.061`, rata-rata gabungan berbobot `3,219424` korban per kejadian terisi. Pada pemicu dengan `terisi >= 20`, rata-rata berbobot tertinggi adalah `monsoon` (`6,482`, `n=112`, total `726`), `tropical_cyclone` (`6,108`, `n=472`, total `2.883`), `earthquake` (`5,230`, `n=87`, total `455`), `continuous_rain` (`5,081`, `n=703`, total `3.572`), dan `mining` (`4,341`, `n=88`, total `382`).
  - Versi `v5` (`121` kelompok, `3` kelompok berpenyebut nol): `9.710` terisi (`2.816` bernilai lebih dari nol, `6.894` bernilai nol), `1.323` kosong, total korban `31.551`, rata-rata gabungan berbobot `3,249331`. Peringkat pemicu (`terisi >= 20`) bergeser menjadi `tropical_cyclone` (`6,318`), `earthquake` (`5,885`), `monsoon` (`5,853`), `continuous_rain` (`5,283`), dan `mining` (`4,456`) akibat gabungan simulasi R4 dan R5.
- Interpretasi: sebagian besar kejadian yang terisi mencatat `0` korban (`74,7%` dari baris terisi di `v0`), sehingga rata-rata korban sangat dipengaruhi oleh kejadian besar yang jumlahnya sedikit.
- Keterbatasan dan batas kesimpulan: rata-rata gabungan wajib dihitung dari total korban dibagi total `terisi`, bukan rata-rata sederhana dari rata-rata kelompok. Hubungan antarvariabel ini bersifat deskriptif dan tidak membuktikan pemicu tertentu menyebabkan tingkat kematian tertentu. Penambahan median dan sebaran lanjutan ditunda sesuai keputusan UJ07 pada D33.
- Pemanfaatan hasil: membantu memprioritaskan kelompok pemicu dan kategori untuk penelaahan dampak korban sambil menjaga transparansi terhadap `1.385` baris kosong di `v0` (`1.323` di `v5`).

## B2. Cakupan sumber pelaporan

- Pertanyaan: perbandingan pola jumlah kejadian tercatat dan jumlah sumber pelaporan berbeda (`source_name`) per tahun pada periode utama katalog.
- Metode dan filter: pada baris asli S1 (`is_synthetic = false`) dengan filter `tahun` antara `2007` dan `2017`, dihitung `count(*)` dan `countDistinct(source_name)` per tahun.
- Sumber hasil: `results/analitik/b2.csv`, `results/analitik/grafik/b2.png`, `docs/bukti/uas/T5_cek_semua.log`.
- Cakupan dan observasi: `11` tahun (`2007` sampai `2017`) mencakup `10.988` kejadian (identik pada `v0` dan `v5` karena tidak ada revisi pada tanggal maupun `source_name`, sedangkan `45` kejadian sebelum `2007` berada di luar rentang B2). Rincian `(tahun: kejadian / sumber berbeda)`: `2007: 412 / 230`, `2008: 553 / 300`, `2009: 423 / 235`, `2010: 1.536 / 605`, `2011: 1.324 / 540`, `2012: 794 / 316`, `2013: 1.132 / 462`, `2014: 1.035 / 524`, `2015: 1.341 / 636`, `2016: 1.183 / 668`, `2017: 1.255 / 700`.
- Interpretasi: jumlah sumber pelaporan naik lebih dari tiga kali lipat dari `230` (2007) menjadi `700` (2017), dan penurunan maupun lonjakan tahunan jumlah kejadian (misalnya lonjakan 2010 ke `1.536` bersama `605` sumber, lalu turun pada 2012 ke `794` bersama `316` sumber) bergerak seiring dengan variasi jumlah sumber.
- Keterbatasan dan batas kesimpulan: B2 menunjukkan indikasi kuat bias cakupan pelaporan dalam katalog, namun pergerakan searah ini tidak membuktikan secara kausal bahwa pertambahan sumber menyebabkan pertambahan kejadian. Koefisien korelasi tidak ditambahkan di luar kontrak.
- Pemanfaatan hasil: menjadi pendamping wajib A1 pada dashboard (D1 dan D4) serta laporan agar pembaca tidak salah menafsirkan kenaikan pencatatan sebagai kenaikan kejadian longsor nyata.

## B3. Dampak revisi katalog

- Pertanyaan: seberapa besar ringkasan katalog berubah dari `v0` ke `v5` sesudah lima putaran revisi R1 sampai R5 diterapkan.
- Metode dan filter: perbandingan Delta `versionAsOf 0` dan `versionAsOf 5` pada baris asli S1 (`is_synthetic = false`), diverifikasi terhadap gabungan tabel koreksi R1 sampai R5 S1 serta hasil Q6 S1 (`v2` dibanding `v5`).
- Sumber hasil: `results/analitik/b3.csv`, `results/analitik/a3.csv`, `results/analitik/a5.csv`, `results/analitik/grafik/b3.png`, `docs/hasil-revisi.md`, `docs/bukti/uas/T5_v5.log`, `docs/bukti/uas/T5_cek_semua.log`, dan `docs/bukti/uas/Q6_delta_s1.log`.
- Cakupan dan observasi: dari `11.033` baris asli S1, sebanyak `3.056` baris (`27,7%`) mengalami perubahan pada sedikitnya satu kolom antara `v0` dan `v5` (tepat sama dengan banyak `event_id` unik gabungan R1 sampai R5 S1, sementara Q6 mencatat `1.697` baris berubah khusus antara `v2` dan `v5` akibat R3 sampai R5).

| Ukuran | Nilai `v0` | Nilai `v5` | Selisih (`v5 - v0`) | Asal putaran |
|---|---|---|---|---|
| `baris_berubah` | 0 | 3.056 | +3.056 | Gabungan R1 sampai R5 (`1.508`, `90`, `110`, `552`, `1.103` dengan irisan) |
| `negara_kosong` | 1.562 | 54 | -1.508 | R1 (inferensi jarak paling jauh 100 km) |
| `test` | 90 | 0 | -90 | R2 (normalisasi `event_import_source`) |
| `exact` | 1.386 | 1.484 | +98 | R3 simulasi (`110` baris dipilih, `12` di antaranya sudah `exact` di `v0`) |
| `korban` | 31.061 | 31.551 | +490 | R4 simulasi (`552` baris dipilih, `490` berkorban terisi di `v0` naik `+1`, `62` null menjadi `0`) |
| `pemicu_unknown` | 1.691 | 2.482 | +791 | R5 simulasi (`1.103` baris dipilih dengan perubahan bersih menambah `unknown` sebesar `791`) |

- Interpretasi: B3 memperlihatkan bahwa revisi berskala sedang (`27,7%` baris) dapat mengubah distribusi negara kosong secara drastis (turun `96,5%` lewat R1) dan menggeser profil pemicu maupun total korban.
- Keterbatasan dan batas kesimpulan: setiap jenis revisi wajib dipisahkan maknanya. R1 adalah inferensi geografis dengan batas 100 km (bukan verifikasi resmi), R2 adalah pembersihan penanda `test`, sedangkan R3 sampai R5 adalah revisi simulasi untuk pengujian biaya storage dan time travel. Perbandingan `v0` dan `v5` bukan A/B testing pengguna dan tidak berarti seluruh nilai `v5` lebih benar secara faktual daripada `v0`.
- Pemanfaatan hasil: mendukung audit sensitivitas ringkasan analitik dan transparansi versi data pada halaman Versi data (D5).

## B4. Ketelitian lokasi

- Pertanyaan: sebaran label `location_accuracy` per negara, khususnya proporsi lokasi presisi tinggi (`exact`) dibanding lokasi kasar (`25 km` atau lebih).
- Metode dan filter: pada baris asli S1 (`is_synthetic = false`), dihitung per kode negara (`XX` untuk kosong) jumlah kejadian, `proporsi_exact`, dan `proporsi_25km_lebih` (himpunan `25km`, `50km`, `100km`, `250km`). Nilai `unknown` dan `kosong` tetap masuk penyebut jumlah kejadian negara.
- Sumber hasil: `results/analitik/b4.csv`, `results/analitik/akurasi.csv`, `results/analitik/grafik/b4.png`, `docs/bukti/uas/T5_cek_semua.log`.
- Cakupan dan observasi: `141` kode negara dari `11.033` kejadian (`569` kombinasi `(kode, akurasi)` di `v0` dan `601` di `v5`).
  - Global `v0`: `exact` sebanyak `1.386` (`12,56%`), kelompok `25 km` atau lebih sebanyak `2.305` (`20,89%`), `unknown` `542` (`4,91%`), dan `kosong` `2` (`0,02%`). Pada lima negara teratas (`v0`), `US` memiliki `proporsi_exact = 0,315842` dan `proporsi_25km_lebih = 0,073864`, sedangkan `IN` (`0,012648` vs `0,315415`), `PH` (`0,005926` vs `0,357037`), `NP` (`0,006237` vs `0,340956`), dan `CN` (`0,004695` vs `0,366197`).
  - Global `v5`: `exact` naik menjadi `1.484` (`13,45%`, dampak simulasi R3) dan `25 km` atau lebih turun sedikit menjadi `2.286` (`20,72%`), `unknown` `537`, dan `kosong` `2`. Pola ketimpangan antarnegara tetap dominan (`US`: `0,325659` exact vs `0,064078` kasar, `IN`: `0,030667` vs `0,284667`).
- Interpretasi: ketelitian lokasi sangat timpang antarnegara. Hampir sepertiga catatan Amerika Serikat berlabel `exact`, sedangkan lebih dari sepertiga catatan di India, Filipina, Nepal, dan Tiongkok berada pada ketelitian `25 km` atau lebih kasar.
- Keterbatasan dan batas kesimpulan: label `location_accuracy` adalah perkiraan ketelitian geocoding pelapor, bukan validasi koordinat terhadap survei lapangan. Penambahan proporsi `exact` pada `v5` berasal dari simulasi R3.
- Pemanfaatan hasil: membantu pengguna menyaring record sebelum analisis spasial rinci dan membatasi klaim lokasi pada negara dengan proporsi akurasi kasar yang tinggi.

## Tinjauan DOC03

- Status pemeriksaan otomatis angka (C50 sampai C59): **LULUS** pada 21 November 2026 (`docs/bukti/uas/T5_v5.log`, `docs/bukti/uas/T5_cek_semua.log`, dan uji gagal `docs/bukti/uas/B3_negatif_v4.log`). Seluruh 9 grafik PNG tersedia di `results/analitik/grafik/`.
- Status tinjauan makna oleh manusia (DOC03): **Menunggu tinjauan manusia**. Sesuai D33, pemeriksaan kebenaran makna narasi (tidak menganggap record S4 sebagai kejadian nyata, tidak mengganti nilai kosong menjadi nol, tidak mengklaim kausalitas, dan memisahkan R1 inferensi dari R3 sampai R5 simulasi) tidak boleh dinyatakan lulus otomatis sebelum peninjau mengisi tabel berikut.

| Peninjau | Tanggal tinjauan | SHA-256 `docs/analisis-uas.md` | Hasil tinjauan | Catatan |
|---|---|---|---|---|
| Belum ditinjau | Belum | Diisi saat tinjauan | Menunggu tinjauan manusia | Periksa kesesuaian makna A1 sampai B4 terhadap syarat DOC03 |
