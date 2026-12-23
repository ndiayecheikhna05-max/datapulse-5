"""B5 – Version Spark du calcul comparatif : pluie moyenne par région et par mois."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.settings import configure_spark, datalake_path, table


def compute_spark_pluie_moyenne(df: DataFrame) -> DataFrame:
    """Calcule la pluie moyenne par région et par mois (AAAA-MM)."""
    return (
        df.filter(
            F.col("region").isNotNull()
            & F.col("ts_event").isNotNull()
            & F.col("precipitation_mm").isNotNull()
        )
        .withColumn("mois", F.date_format(F.col("ts_event").cast("timestamp"), "yyyy-MM"))
        .groupBy("region", "mois")
        .agg(F.round(F.avg(F.col("precipitation_mm").cast("double")), 4).alias("pluie_moyenne_mm"))
        .orderBy("region", "mois")
    )


if __name__ == "__main__":
    import time

    # Même entrée que Hadoop Streaming (le CSV exporté) et sortie dans HDFS : comparaison équitable.
    spark = SparkSession.builder.appName("datapulse-b5-spark-pluie").getOrCreate()
    configure_spark(spark)
    try:
        debut = time.perf_counter()
        df_csv = spark.read.csv(datalake_path("silver", "mesures_meteo_csv")).toDF(
            "region", "ts_event", "precipitation_mm"
        )
        resultat = compute_spark_pluie_moyenne(df_csv)
        resultat.write.mode("overwrite").csv(datalake_path("gold", "spark_pluie_moyenne"))
        print(f"[B5] Spark : {resultat.count()} groupes, {time.perf_counter() - debut:.1f} s")
        if spark.catalog.tableExists(table("silver", "mesures_meteo")):
            print(f"[B5] lignes silver : {spark.table(table('silver', 'mesures_meteo')).count()}")
    finally:
        spark.stop()
