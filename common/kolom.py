"""Daftar kolom asli CSV GLC (31 kolom, urutan sama dengan header file sumber).

Modul ini sengaja tidak mengimpor pyspark supaya bisa dipakai skrip biasa.
"""

KOLOM_ASLI = [
    "source_name",
    "source_link",
    "event_id",
    "event_date",
    "event_time",
    "event_title",
    "event_description",
    "location_description",
    "location_accuracy",
    "landslide_category",
    "landslide_trigger",
    "landslide_size",
    "landslide_setting",
    "fatality_count",
    "injury_count",
    "storm_name",
    "photo_link",
    "notes",
    "event_import_source",
    "event_import_id",
    "country_name",
    "country_code",
    "admin_division_name",
    "admin_division_population",
    "gazeteer_closest_point",
    "gazeteer_distance",
    "submitted_date",
    "created_date",
    "last_edited_date",
    "longitude",
    "latitude",
]

JUMLAH_KOLOM = 31
KOLOM_ID = "event_id"
KOLOM_KORBAN = "fatality_count"
KOLOM_TAHUN = "tahun"  # kolom tambahan hanya untuk partisi, bukan bagian dari 31 kolom asli

# Angka acuan dari profil CSV (lihat docs/profil-data.md)
JUMLAH_RECORD_DIHARAPKAN = 11033
JUMLAH_ANGGOTA_ZSET_DIHARAPKAN = 9648  # 11.033 dikurangi 1.385 baris tanpa fatality_count

assert len(KOLOM_ASLI) == JUMLAH_KOLOM
