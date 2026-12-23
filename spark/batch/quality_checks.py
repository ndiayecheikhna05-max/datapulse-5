"""B7 – Contrôles qualité (unicité, non-nullité, fraîcheur) et supervision du streaming."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.settings import configure_spark, table


# Open-Meteo Archive (ERA5) publie les données avec ~5 jours de retard et l'ingestion s'arrête
# à J-6 (ingestion/openmeteo_archive.py, DELAI_ARCHIVE_JOURS) : la donnée silver la plus récente
# a donc normalement 6 à 7 jours. Seuil de fraîcheur batch = 8 jours (au-delà : ingestion bloquée).
MAX_AGE_BATCH_MINUTES = 8 * 24 * 60


class QualityCheckError(AssertionError):
    """Levée lorsqu'un contrôle qualité ou de fraîcheur échoue."""


def check_key_uniqueness(df: DataFrame, key_cols: list[str]) -> int:
    """Vérifie l'unicité des clés composites ; retourne le nombre total de lignes."""
    total = df.count()
    distinct_count = df.select(*key_cols).distinct().count()
    if total != distinct_count:
        raise QualityCheckError(
            f"Doublons détectés sur les clés {key_cols} : {total} lignes vs {distinct_count} clés uniques"
        )
    return total


def check_no_nulls(df: DataFrame, required_cols: list[str]) -> None:
    """Vérifie l'absence de valeurs nulles dans les colonnes obligatoires."""
    null_counts = {}
    for col in required_cols:
        n = df.filter(F.col(col).isNull()).count()
        if n > 0:
            null_counts[col] = n
    if null_counts:
        raise QualityCheckError(f"Valeurs nulles détectées dans les colonnes obligatoires : {null_counts}")


def check_data_freshness(
    df: DataFrame,
    ts_col: str,
    max_age_minutes: int,
    reference_time: datetime | None = None,
) -> datetime:
    """Vérifie que la donnée la plus récente a moins de `max_age_minutes`."""
    row = df.agg(F.max(F.col(ts_col)).alias("max_ts")).collect()[0]
    max_ts = row["max_ts"]
    if max_ts is None:
        raise QualityCheckError(f"Aucune donnée disponible (colonne {ts_col} vide)")

    ref = reference_time or datetime.now(timezone.utc)
    if max_ts.tzinfo is None:
        max_ts = max_ts.replace(tzinfo=timezone.utc)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=timezone.utc)

    age = ref - max_ts
    if age > timedelta(minutes=max_age_minutes):
        raise QualityCheckError(
            f"Données périmées sur {ts_col} : âge={age}, seuil={max_age_minutes} min (max_ts={max_ts.isoformat()})"
        )
    return max_ts


def check_streaming_liveness(
    df: DataFrame,
    ts_col: str = "updated_at",
    max_age_minutes: int = 5,
    reference_time: datetime | None = None,
) -> datetime:
    """Vérifie que le job de streaming produit encore des données récentes (< 5 min par défaut)."""
    return check_data_freshness(
        df, ts_col=ts_col, max_age_minutes=max_age_minutes, reference_time=reference_time
    )


def run_quality_suite(spark: SparkSession, mode: str = "batch", max_age_minutes: int = MAX_AGE_BATCH_MINUTES) -> None:
    """Exécute la suite de contrôles qualité sur le lakehouse Iceberg."""
    if mode in ("batch", "all"):
        df_silver = spark.table(table("silver", "mesures_meteo"))
        check_key_uniqueness(df_silver, ["mesure_id"])
        check_no_nulls(df_silver, ["mesure_id", "ts_event", "region", "localite_code", "temperature_c"])
        check_data_freshness(df_silver, "ts_event", max_age_minutes=max_age_minutes)

        df_fact = spark.table(table("gold", "fait_mesure_meteo"))
        check_key_uniqueness(df_fact, ["mesure_id"])
        check_no_nulls(df_fact, ["mesure_id", "temps_id", "localite_id", "ts_event", "region"])

    if mode in ("streaming", "all"):
        df_stream = spark.table(table("gold", "indicateurs_temps_reel"))
        check_no_nulls(df_stream, ["window_start", "region", "computed_at"])
        check_streaming_liveness(df_stream, ts_col="computed_at", max_age_minutes=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Contrôles qualité DataPulse (B7)")
    parser.add_argument("--mode", choices=["batch", "streaming", "all"], default="batch")
    parser.add_argument("--max-age-minutes", type=int, default=MAX_AGE_BATCH_MINUTES)
    args = parser.parse_args()
    spark_session = SparkSession.builder.appName("datapulse-quality-checks").getOrCreate()
    configure_spark(spark_session)
    try:
        run_quality_suite(spark_session, mode=args.mode, max_age_minutes=args.max_age_minutes)
    finally:
        spark_session.stop()
