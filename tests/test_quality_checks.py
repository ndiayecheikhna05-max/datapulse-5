"""Tests unitaires pour les contrôles qualité et la supervision streaming (B7)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from spark.batch.quality_checks import (
    QualityCheckError,
    check_data_freshness,
    check_key_uniqueness,
    check_no_nulls,
    check_streaming_liveness,
)


def test_quality_checks_unicite_et_non_nullite(spark):
    df_ok = spark.createDataFrame([(1, "Dakar"), (2, "Kolda")], ["id", "region"])
    assert check_key_uniqueness(df_ok, ["id"]) == 2
    check_no_nulls(df_ok, ["id", "region"])

    df_dup = spark.createDataFrame([(1, "Dakar"), (1, "Dakar")], ["id", "region"])
    with pytest.raises(QualityCheckError, match="Doublons"):
        check_key_uniqueness(df_dup, ["id"])

    df_null = spark.createDataFrame([(1, None)], "id int, region string")
    with pytest.raises(QualityCheckError, match="nulles"):
        check_no_nulls(df_null, ["id", "region"])


def test_quality_checks_fraicheur_et_supervision_streaming(spark):
    now = datetime(2026, 8, 15, 12, 0, 0, tzinfo=timezone.utc)
    recent = (now - timedelta(minutes=2)).isoformat()
    stale = (now - timedelta(minutes=15)).isoformat()

    df_recent = spark.createDataFrame([(recent,)], ["updated_at"]).withColumn(
        "updated_at", F.col("updated_at").cast("timestamp")
    )
    check_data_freshness(df_recent, "updated_at", max_age_minutes=10, reference_time=now)
    check_streaming_liveness(df_recent, "updated_at", max_age_minutes=5, reference_time=now)

    df_stale = spark.createDataFrame([(stale,)], ["updated_at"]).withColumn(
        "updated_at", F.col("updated_at").cast("timestamp")
    )
    with pytest.raises(QualityCheckError, match="périmées"):
        check_streaming_liveness(df_stale, "updated_at", max_age_minutes=5, reference_time=now)


def test_seuil_fraicheur_batch_tient_compte_du_retard_era5():
    """La donnée Open-Meteo Archive a ~6 jours de retard : un seuil de 24 h échouerait chaque jour."""
    from ingestion.openmeteo_archive import DELAI_ARCHIVE_JOURS
    from spark.batch.quality_checks import MAX_AGE_BATCH_MINUTES

    assert MAX_AGE_BATCH_MINUTES > (DELAI_ARCHIVE_JOURS + 1) * 24 * 60
