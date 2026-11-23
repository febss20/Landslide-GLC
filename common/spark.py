"""Pembuat SparkSession bersama dan dua pembantu jalur HDFS (Storage Engineer B).

Tidak ada logika data di sini. Mode Spark: lokal (`local[*]`) di dalam container `spark`.
"""
import os

from pyspark.sql import SparkSession

# delta-spark 3.2.1 memakai Scala 2.12 untuk Spark 3.5.x. Versi mengikuti requirements.txt dan docs/versi.md.
PAKET_DELTA = "io.delta:delta-spark_2.12:3.2.1"


def buat_spark(nama_app: str, delta: bool = True) -> SparkSession:
    builder = (
        SparkSession.builder.appName(nama_app)
        .master("local[*]")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "8"))
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # Klien Spark tidak membaca hdfs-site milik NameNode dan akan meminta replikasi 3.
        # Kontrak menyebut replikasi 1 (satu DataNode), jadi disamakan di sini.
        .config("spark.hadoop.dfs.replication", "1")
    )
    if delta:
        builder = (
            builder.config("spark.jars.packages", PAKET_DELTA)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def _sistem_berkas(spark: SparkSession, uri: str):
    jalur = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return jalur.getFileSystem(spark._jsc.hadoopConfiguration()), jalur


def jalur_ada(spark: SparkSession, uri: str) -> bool:
    fs, jalur = _sistem_berkas(spark, uri)
    return fs.exists(jalur)


def hapus_jalur(spark: SparkSession, uri: str) -> None:
    """Hapus folder di HDFS beserta isinya. Dipakai opsi muat ulang."""
    fs, jalur = _sistem_berkas(spark, uri)
    if fs.exists(jalur):
        fs.delete(jalur, True)
