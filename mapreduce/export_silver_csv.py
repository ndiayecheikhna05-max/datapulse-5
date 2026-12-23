"""B5 – Export de `silver.mesures_meteo` en CSV pour Hadoop Streaming."""
from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.settings import configure_spark, datalake_path, table

DEFAULT_OUTPUT = datalake_path("silver", "mesures_meteo_csv")


def export_silver_to_csv(spark: SparkSession, output_path: str = DEFAULT_OUTPUT) -> None:
    """Exporte les colonnes (region, ts_event, precipitation_mm) sans en-tête."""
    df = spark.table(table("silver", "mesures_meteo")).select(
        F.col("region"),
        F.date_format(F.col("ts_event"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("ts_event"),
        F.col("precipitation_mm"),
    )
    df.write.mode("overwrite").option("header", "false").csv(output_path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Export silver météo vers CSV (B5)")
    parser.add_argument("--output", default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    spark_session = SparkSession.builder.appName("datapulse-b5-export-csv").getOrCreate()
    configure_spark(spark_session)
    try:
        export_silver_to_csv(spark_session, output_path=args.output)
    finally:
        spark_session.stop()
