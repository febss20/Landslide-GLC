import re
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from common.kolom import KOLOM_ASLI, KOLOM_TAHUN

SKEMA_MENTAH = StructType([StructField(nama, StringType(), True) for nama in KOLOM_ASLI])

OPSI_BACA = {
    "header": "true",
    "multiLine": "true",
    "quote": '"',
    "escape": '"',
    "encoding": "UTF-8",
    "mode": "FAILFAST",
    "ignoreLeadingWhiteSpace": "false",
    "ignoreTrailingWhiteSpace": "false",
    "enforceSchema": "false",
}

OPSI_TULIS_EKSPOR = {
    "header": "true",
    "quote": '"',
    "escape": '"',
    "encoding": "UTF-8",
    "ignoreLeadingWhiteSpace": "false",
    "ignoreTrailingWhiteSpace": "false",
}


def baca_csv_mentah(spark: SparkSession, jalur: str) -> DataFrame:
    return spark.read.format("csv").options(**OPSI_BACA).schema(SKEMA_MENTAH).load(jalur)


def tambah_tahun(df: DataFrame) -> DataFrame:
    ekstraksi_tahun = F.regexp_extract(F.col("event_date"), r"^\d{2}/\d{2}/(\d{4})", 1)
    kondisi_valid = (ekstraksi_tahun.isNotNull()) & (ekstraksi_tahun != "")
    return df.withColumn(
        KOLOM_TAHUN,
        F.when(kondisi_valid, ekstraksi_tahun).otherwise(F.lit("tidak_diketahui")),
    )


def tulis_csv_ekspor(df: DataFrame, jalur_folder: str) -> None:
    """Tulis tepat 31 kolom asli (tanpa `tahun`) ke satu part-*.csv. Kolom asli yang hilang membatalkan ekspor (D26)."""
    hilang = [kolom for kolom in KOLOM_ASLI if kolom not in df.columns]
    if hilang:
        raise ValueError(f"Ekspor dibatalkan, kolom asli hilang di DataFrame: {hilang}")
    df.select(*KOLOM_ASLI).coalesce(1).write.format("csv").options(**OPSI_TULIS_EKSPOR).mode("overwrite").save(jalur_folder)


# Kontrak UAS bagian 2.1, D30. Opsi dan skema mentah tidak diubah.
from pyspark.sql.types import LongType, IntegerType, TimestampType, DoubleType, BooleanType
from common.kolom import KOLOM_BERSIH

TIPE_BERSIH = {
    "event_id": LongType(), "event_date": TimestampType(),
    "tahun": IntegerType(), "bulan": IntegerType(),
    "fatality_count": IntegerType(), "injury_count": IntegerType(),
    "latitude": DoubleType(), "longitude": DoubleType(),
    "is_synthetic": BooleanType(), "source_event_id": LongType(),
}
WAJIB_TERISI = {"event_id", "event_date", "tahun", "bulan", "latitude", "longitude",
               "source_name", "is_synthetic", "source_event_id"}
SKEMA_BERSIH = StructType([
    StructField(k, TIPE_BERSIH.get(k, StringType()), k not in WAJIB_TERISI)
    for k in KOLOM_BERSIH
])
OPSI_BACA_BERSIH = dict(OPSI_BACA, timestampFormat="yyyy-MM-dd HH:mm:ss")
POLA_TANGGAL = "MM/dd/yyyy hh:mm:ss a"


def baca_csv_bersih(spark: SparkSession, jalur: str) -> DataFrame:
    return spark.read.format("csv").options(**OPSI_BACA_BERSIH).schema(SKEMA_BERSIH).load(jalur)


def bersihkan(df_mentah: DataFrame) -> DataFrame:
    hilang = set(KOLOM_ASLI) - set(df_mentah.columns)
    if hilang:
        raise ValueError(f"Kolom mentah hilang: {sorted(hilang)}")
    if df_mentah.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Zona waktu Spark harus UTC")
    df = df_mentah.select(*[
        F.when(F.col(k) == "", None).otherwise(F.col(k)).alias(k) for k in KOLOM_ASLI
    ])
    konversi = {"event_id": "bigint", "fatality_count": "int", "injury_count": "int",
                "latitude": "double", "longitude": "double"}
    ekspresi = {k: F.col(k).cast(t) for k, t in konversi.items()}
    ekspresi["event_date"] = F.to_timestamp("event_date", POLA_TANGGAL)
    gagal = df.agg(*[
        F.sum(F.when(F.col(k).isNotNull() & e.isNull(), 1).otherwise(0)).alias(k)
        for k, e in ekspresi.items()
    ]).first().asDict()
    if any(v for v in gagal.values()):
        raise ValueError(f"Nilai hilang karena konversi: {gagal}")
    for k, e in ekspresi.items():
        df = df.withColumn(k, e)
    df = (df.withColumn("tahun", F.year("event_date"))
            .withColumn("bulan", F.month("event_date"))
            .withColumn("is_synthetic", F.lit(False))
            .withColumn("source_event_id", F.col("event_id")))
    hasil = df.select(*KOLOM_BERSIH)
    kosong = hasil.agg(*[F.sum(F.col(k).isNull().cast("int")).alias(k) for k in sorted(WAJIB_TERISI)]).first().asDict()
    if any(v for v in kosong.values()):
        raise ValueError(f"Kolom wajib kosong: {kosong}")
    return hasil


def tulis_csv_bersih(df: DataFrame, jalur_folder: str) -> None:
    if set(df.columns) != set(KOLOM_BERSIH):
        raise ValueError("Kolom keluaran harus tepat 23 kolom bersih")
    (df.select(*KOLOM_BERSIH).coalesce(1).write.format("csv")
       .options(**dict(OPSI_TULIS_EKSPOR, timestampFormat="yyyy-MM-dd HH:mm:ss", lineSep="\n"))
       .mode("errorifexists").save(jalur_folder))
