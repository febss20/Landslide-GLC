from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

import common.kolom as kolom_mod
from common.kolom import KOLOM_ASLI, KOLOM_TAHUN

_DEFAULT_CLEAN_COLUMNS = [
    "event_id",
    "event_date",
    "tahun",
    "bulan",
    "event_title",
    "event_description",
    "landslide_category",
    "landslide_trigger",
    "landslide_size",
    "landslide_setting",
    "fatality_count",
    "injury_count",
    "country_name",
    "country_code",
    "admin_division_name",
    "location_accuracy",
    "latitude",
    "longitude",
    "storm_name",
    "source_name",
    "event_import_source",
    "is_synthetic",
    "source_event_id",
]

KOLOM_BERSIH = getattr(kolom_mod, "KOLOM_BERSIH", _DEFAULT_CLEAN_COLUMNS)
POLA_TANGGAL = "MM/dd/yyyy hh:mm:ss a"
_DERIVED_CLEAN_COLUMNS = {"tahun", "bulan", "is_synthetic", "source_event_id"}
_NON_NULLABLE_CLEAN_COLUMNS = (
    "event_id",
    "event_date",
    "tahun",
    "bulan",
    "latitude",
    "longitude",
    "source_name",
    "is_synthetic",
    "source_event_id",
)

SKEMA_MENTAH = StructType([StructField(nama, StringType(), True) for nama in KOLOM_ASLI])

_CLEAN_FIELD_SPECS = {
    "event_id": (LongType(), False),
    "event_date": (TimestampType(), False),
    "tahun": (IntegerType(), False),
    "bulan": (IntegerType(), False),
    "event_title": (StringType(), True),
    "event_description": (StringType(), True),
    "landslide_category": (StringType(), True),
    "landslide_trigger": (StringType(), True),
    "landslide_size": (StringType(), True),
    "landslide_setting": (StringType(), True),
    "fatality_count": (IntegerType(), True),
    "injury_count": (IntegerType(), True),
    "country_name": (StringType(), True),
    "country_code": (StringType(), True),
    "admin_division_name": (StringType(), True),
    "location_accuracy": (StringType(), True),
    "latitude": (DoubleType(), False),
    "longitude": (DoubleType(), False),
    "storm_name": (StringType(), True),
    "source_name": (StringType(), False),
    "event_import_source": (StringType(), True),
    "is_synthetic": (BooleanType(), False),
    "source_event_id": (LongType(), False),
}

SKEMA_BERSIH = StructType(
    [StructField(name, *_CLEAN_FIELD_SPECS[name]) for name in KOLOM_BERSIH]
)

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

OPSI_BACA_BERSIH = {
    **OPSI_BACA,
    "timestampFormat": "yyyy-MM-dd HH:mm:ss",
    "nullValue": "",
}

OPSI_TULIS_BERSIH = {
    **OPSI_TULIS_EKSPOR,
    "timestampFormat": "yyyy-MM-dd HH:mm:ss",
    "nullValue": "",
    "lineSep": "\n",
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


def baca_csv_bersih(spark: SparkSession, jalur: str) -> DataFrame:
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark.read.format("csv").options(**OPSI_BACA_BERSIH).schema(SKEMA_BERSIH).load(jalur)


def bersihkan(df_mentah: DataFrame, pola_tanggal: str = POLA_TANGGAL) -> DataFrame:
    df_mentah.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    required_source_cols = [col for col in KOLOM_BERSIH if col not in _DERIVED_CLEAN_COLUMNS]
    missing_cols = [col for col in required_source_cols if col not in df_mentah.columns]
    if missing_cols:
        raise ValueError(f"Kolom sumber hilang di DataFrame: {missing_cols}")

    normalized_df = df_mentah
    for field in df_mentah.schema.fields:
        if isinstance(field.dataType, StringType):
            normalized_df = normalized_df.withColumn(
                field.name,
                F.when(F.col(field.name) == "", None).otherwise(F.col(field.name)),
            )

    event_id_col = F.col("event_id").cast("bigint")
    event_date_col = F.to_timestamp(F.col("event_date"), pola_tanggal)
    converted_exprs = {
        "event_id": event_id_col,
        "event_date": event_date_col,
        "tahun": F.year(event_date_col),
        "bulan": F.month(event_date_col),
        "fatality_count": F.col("fatality_count").cast("int"),
        "injury_count": F.col("injury_count").cast("int"),
        "latitude": F.col("latitude").cast("double"),
        "longitude": F.col("longitude").cast("double"),
        "is_synthetic": F.lit(False),
        "source_event_id": event_id_col,
    }

    agg_exprs = []
    for col_name in required_source_cols:
        agg_exprs.append(
            F.sum(F.when(F.col(col_name).isNull(), 1).otherwise(0)).alias(f"before__{col_name}")
        )
        after_expr = converted_exprs.get(col_name, F.col(col_name))
        agg_exprs.append(
            F.sum(F.when(after_expr.isNull(), 1).otherwise(0)).alias(f"after__{col_name}")
        )
    for derived_col in _DERIVED_CLEAN_COLUMNS:
        agg_exprs.append(
            F.sum(F.when(converted_exprs[derived_col].isNull(), 1).otherwise(0)).alias(f"after__{derived_col}")
        )

    try:
        null_stats = normalized_df.agg(*agg_exprs).first().asDict()
    except Exception as exc:
        raise ValueError(f"Konversi tipe atau event_date gagal: {exc}") from exc
    conversion_losses = {}
    for col_name in required_source_cols:
        before_count = int(null_stats[f"before__{col_name}"] or 0)
        after_count = int(null_stats[f"after__{col_name}"] or 0)
        if before_count != after_count:
            conversion_losses[col_name] = (before_count, after_count)
    if conversion_losses:
        raise ValueError(f"Konversi tipe menghilangkan nilai terisi (sebelum, sesudah): {conversion_losses}")

    null_violations = {
        col_name: int(null_stats[f"after__{col_name}"] or 0)
        for col_name in _NON_NULLABLE_CLEAN_COLUMNS
        if int(null_stats[f"after__{col_name}"] or 0) != 0
    }
    if null_violations:
        raise ValueError(f"Kolom wajib terisi memiliki nilai null: {null_violations}")

    cleaned_df = normalized_df
    for col_name, expr in converted_exprs.items():
        cleaned_df = cleaned_df.withColumn(col_name, expr)
    return cleaned_df.select(*KOLOM_BERSIH)


def tulis_csv_bersih(df: DataFrame, jalur_folder: str) -> None:
    df.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    missing_cols = [col for col in KOLOM_BERSIH if col not in df.columns]
    if missing_cols:
        raise ValueError(f"Penulisan dibatalkan, kolom bersih hilang di DataFrame: {missing_cols}")
    (
        df.select(*KOLOM_BERSIH)
        .coalesce(1)
        .write.format("csv")
        .options(**OPSI_TULIS_BERSIH)
        .mode("overwrite")
        .save(jalur_folder)
    )
