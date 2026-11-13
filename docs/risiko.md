# Risiko UTS dan cadangan

Dipegang Project Lead. Perbarui kalau ada risiko baru atau risiko yang sudah terjadi.

| Risiko | Tanda | Tindakan |
|---|---|---|
| Spark memecah record multiline | Jumlah baris lebih dari 11.033 atau kolom bergeser | Pakai multiLine, quote, dan escape yang sama, lalu cek 7 event_id multiline sejak hari 1 |
| Versi delta-spark tidak cocok dengan Spark | Kesalahan saat menulis atau membaca Delta | Versi dikunci pada hari 1. Cadangan: library deltalake (delta-rs) untuk menulis dan membaca v0 |
| Karakter non-ASCII rusak | Hash baris tidak cocok pada record tertentu | Tetapkan UTF-8 di pembacaan dan di ekspor, lalu periksa record yang selisih |
| Nilai kosong berubah jadi teks lain | Jumlah nilai kosong per kolom berbeda dari CSV | Samakan perlakuan nilai kosong di semua skrip lewat modul baca bersama |
| HDFS dan Spark berat di laptop | Job gagal karena memori | Kurangi shuffle partition dan memori executor, tutup aplikasi lain |
| Anggota berhalangan | Tugas tertunda lebih dari satu hari | Pakai cadangan peran di tab Pembagian Peran |
| Isi HDFS hilang | `datanode` berstatus `Exited (0)` dan `/glc` kosong sesudah `docker compose stop` lalu `start` | HDFS tidak memakai volume dan NameNode memformat ulang direktorinya tiap dinyalakan. Pulihkan dengan `docker compose down`, `up -d`, `python scripts/salin_ke_hdfs.py`, lalu muat ulang (`docker/README.md`) |
| Alat bukti terlalu longgar | Ekspor rusak (kolom hilang, kolom `tahun`, baris kosong) tetap LULUS | Alat diuji dengan ekspor rusak buatan. Setiap alat bukti harus punya uji yang membuktikan ia bisa GAGAL |
| Uji muat ulang hanya memakai jalur sukses | Cacat di jalur gagal tidak terlihat (misalnya tabel terhapus saat sumber hilang) | Uji juga penolakan dan sumber hilang, bukan hanya dua kali sukses |
| Klaim ditulis tanpa diperiksa | Catatan menyebut sebab selisih yang ternyata tidak ada | Telusuri sampai tingkat byte sebelum menulis sebab, lalu koreksi catatan yang salah |
| Hasil hanya terbukti di satu komputer | Semua uji dijalankan Project Lead di Windows 11 dengan Docker Desktop | Diterima (D29). Gate 1 dijalankan dari clone baru `main` dengan volume dan image `spark` dihapus serta jar Delta diunduh ulang (`docs/bukti/uji_gate1_clone_baru.log`). Komputer dengan sistem operasi lain belum teruji |

Yang sudah terjadi selama UTS: anggota tidak melapor (Storage Engineer B hari 1, Storage Engineer A hari 2 sampai 5, dan Data Collection Engineer hari 4 dan 5, sehingga Project Lead menulis tugas mereka atas D20), isi HDFS hilang (hari 3), alat hash acuan terlalu longgar (hari 3), cacat jalur gagal pada `delta/muat_raw.py` (hari 4), dan klaim penulisan kutip yang salah (hari 3, dikoreksi hari 4). Tidak ada yang mengubah angka acuan atau hasil round-trip. Tinjauan pemilik atas pekerjaan yang ditulis Project Lead tidak lagi menjadi syarat penutupan UTS (D29).
