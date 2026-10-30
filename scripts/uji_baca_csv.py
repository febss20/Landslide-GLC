import sys
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from common.baca_csv import baca_csv_mentah, tambah_tahun
from common.config import RAW_CSV
from common.kolom import KOLOM_ASLI, KOLOM_TAHUN, JUMLAH_RECORD_DIHARAPKAN

MULTILINE_IDS = ["955", "4713", "7148", "10276", "10799", "10568", "10979"]


def uji_modul_baca_csv():
    spark = SparkSession.builder.appName("uji_baca_csv").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Membaca dataset dari: {RAW_CSV}")
    df_mentah = baca_csv_mentah(spark, RAW_CSV)

    jumlah_baris = df_mentah.count()
    print(f"1. Jumlah baris: {jumlah_baris} (diharapkan: {JUMLAH_RECORD_DIHARAPKAN})")
    assert jumlah_baris == JUMLAH_RECORD_DIHARAPKAN, f"Jumlah baris salah: {jumlah_baris}"

    print(f"2. Memeriksa kolom: {len(df_mentah.columns)} kolom")
    assert df_mentah.columns == KOLOM_ASLI, "Daftar nama kolom tidak cocok dengan KOLOM_ASLI"

    for field in df_mentah.schema.fields:
        assert field.dataType.simpleString() == "string", f"Tipe kolom {field.name} bukan string"

    df_tahun = tambah_tahun(df_mentah)
    assert KOLOM_TAHUN in df_tahun.columns, f"Kolom {KOLOM_TAHUN} tidak ditemukan"

    tahun_unik = [baris[0] for baris in df_tahun.select(KOLOM_TAHUN).distinct().collect()]
    print(f"3. Variasi tahun partisi: {len(tahun_unik)} nilai (1988-2017)")
    assert len(tahun_unik) == 21, f"Jumlah tahun salah: {len(tahun_unik)}"
    assert "tidak_diketahui" not in tahun_unik, "Ditemukan nilai tahun tidak diketahui"

    df_ml = df_mentah.filter(F.col("event_id").isin(MULTILINE_IDS)).collect()
    print(f"4. Record multiline terbaca: {len(df_ml)}/7 record")
    assert len(df_ml) == 7, f"Jumlah record multiline salah: {len(df_ml)}"

    for baris in df_ml:
        deskripsi = baris["event_description"]
        assert deskripsi is not None and "\n" in deskripsi, f"Record {baris['event_id']} kehilangan newline"

    print("Semua uji baca_csv.py berhasil LULUS.")
    spark.stop()


if __name__ == "__main__":
    uji_modul_baca_csv()
