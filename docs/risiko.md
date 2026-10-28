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
