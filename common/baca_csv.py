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
