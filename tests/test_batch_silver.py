"""Tests unitaires PySpark pour le job bronze -> silver (B2)."""
from __future__ import annotations

import json
import pytest

pytest.importorskip("pyspark")

from spark.batch.bronze_to_silver import (  # noqa: E402
    bronze_glob_for_date,
    clean_capteurs_silver,
    clean_meteo_silver,
    decode_openmeteo_raw_json,
    extract_bronze_file_metadata,
    get_hash_salt,
    keep_latest_ingestion,
    transform_openmeteo_hourly,
)


def test_get_hash_salt_exige_variable_env(monkeypatch):
    monkeypatch.delenv("HASH_SALT", raising=False)
    with pytest.raises(RuntimeError, match="HASH_SALT"):
        get_hash_salt()
    monkeypatch.setenv("HASH_SALT", "sel-secret-test")
    assert get_hash_salt() == "sel-secret-test"


def test_clean_meteo_silver_dedoublonne_et_rejette_anomalies(spark):
    rows = [
        ("openmeteo_archive", "2026-06-15T12:00:00Z", "Dakar", "dakar", 31.5, 65.0, 2.0, 14.0, 4.5, 0.25),
        ("openmeteo_archive", "2026-06-15T12:00:00Z", "Dakar", "dakar", 31.5, 65.0, 2.0, 14.0, 4.5, 0.25),
        ("openmeteo_archive", "2026-06-15T13:00:00Z", "Dakar", "dakar", None, 60.0, 0.0, 10.0, 4.0, 0.24),
        ("openmeteo_archive", "2026-06-15T14:00:00Z", "Matam", "matam", 95.0, 20.0, 0.0, 12.0, 6.0, 0.10),
    ]
    cols = [
        "source", "ts_event", "region", "localite_code",
        "temperature_c", "humidite_air_pct", "precipitation_mm", "vent_kmh",
        "evapotranspiration_mm", "humidite_sol_m3m3",
    ]
    df = spark.createDataFrame(rows, cols)
    silver, quarantine = clean_meteo_silver(df)

    assert silver.count() == 1
    assert quarantine.count() == 2
    motifs = sorted(r.motif_rejet for r in quarantine.collect())
    assert "temperature_c hors bornes [-10, 65]" in motifs
    assert "temperature_c manquant" in motifs


def test_clean_capteurs_silver_pseudonymise_et_filtre_quarantaine(spark):
    rows = [
        ("evt-1", "capteur_simule", "2026-07-01T10:00:00Z", "Kolda", "kolda", "PARC-0001", "AGR-00042", "arachide", 33.0, 70.0, 0.30, 1.5, 8.0),
        ("evt-1", "capteur_simule", "2026-07-01T10:00:00Z", "Kolda", "kolda", "PARC-0001", "AGR-00042", "arachide", 33.0, 70.0, 0.30, 1.5, 8.0),
        ("evt-2", "capteur_simule", "2026-07-01T10:05:00Z", None, "kolda", "PARC-0002", "AGR-00043", "mil", 34.0, 68.0, 0.25, 0.0, 9.0),
    ]
    cols = [
        "event_id", "source", "ts_event", "region", "localite_code",
        "parcelle_id", "agriculteur_id", "culture",
        "temperature_c", "humidite_air_pct", "humidite_sol_m3m3", "precipitation_mm", "vent_kmh",
    ]
    df = spark.createDataFrame(rows, cols)
    silver, quarantine = clean_capteurs_silver(df, salt="sel-test")

    assert silver.count() == 1
    row = silver.collect()[0]
    assert row.agriculteur_id != "AGR-00042"
    assert len(row.agriculteur_id) == 64
    assert quarantine.count() == 1
    assert quarantine.collect()[0].motif_rejet == "region manquant"


def test_decode_raw_json_et_transform_openmeteo_hourly(spark):
    raw_json = json.dumps({
        "hourly": {
            "time": ["2025-08-01T00:00", "2025-08-01T01:00"],
            "temperature_2m": [27.0, 26.5],
            "relative_humidity_2m": [82.0, 84.0],
            "precipitation": [0.0, 1.2],
            "wind_speed_10m": [11.0, 12.0],
            "et0_fao_evapotranspiration": [0.1, 0.1],
            "soil_moisture_0_to_7cm": [0.22, 0.24],
        }
    })
    df_bronze = spark.createDataFrame([("dakar", "Dakar", raw_json)], ["localite_code", "region", "raw_json"])
    decoded = decode_openmeteo_raw_json(df_bronze)
    flat = transform_openmeteo_hourly(decoded)
    silver, quarantine = clean_meteo_silver(flat)
    assert silver.count() == 2
    assert quarantine.count() == 0


def test_bronze_glob_suit_l_arborescence_datee():
    # Racine locale par défaut (DATALAKE_DIR absent) ; /datalake/g5 sur le serveur UASZ.
    assert bronze_glob_for_date("2026-12-12") == (
        "hdfs://namenode:8020/datalake/bronze/openmeteo_archive/date=2026-12-12/annee=*/*.json"
    )
    assert bronze_glob_for_date(None).endswith("/openmeteo_archive/date=*/annee=*/*.json")


def test_bronze_garde_le_depot_le_plus_recent(spark):
    racine = "hdfs://namenode:8020/datalake/bronze/openmeteo_archive"
    rows = [
        (f"{racine}/date=2026-12-11/annee=2026/dakar.json", "ancien"),
        (f"{racine}/date=2026-12-12/annee=2026/dakar.json", "recent"),
        (f"{racine}/date=2026-12-11/annee=2020/dakar.json", "2020"),
        (f"{racine}/date=2026-12-12/annee=2026/kolda.json", "kolda"),
    ]
    df = spark.createDataFrame(rows, ["file_path", "raw_json"])
    result = keep_latest_ingestion(extract_bronze_file_metadata(df)).collect()
    par_cle = {(r.localite_code, r.annee): r for r in result}
    assert len(result) == 3  # une seule ligne par (localité, année)
    assert par_cle[("dakar", 2026)].raw_json == "recent"
    assert str(par_cle[("dakar", 2026)].date_ingestion) == "2026-12-12"
    assert par_cle[("dakar", 2020)].raw_json == "2020"
    assert par_cle[("kolda", 2026)].raw_json == "kolda"


def test_chemin_du_fichier_brut_est_deterministe(spark, tmp_path):
    """Iceberg refuse un MERGE dont la condition dépend d'une expression non déterministe
    (input_file_name()) : le chemin est lu dans la colonne _metadata.file_path."""
    from pyspark.sql import functions as F

    dossier = tmp_path / "date=2026-12-15" / "annee=2026"
    dossier.mkdir(parents=True)
    (dossier / "dakar.json").write_text('{"latitude": 14.7}', encoding="utf-8")
    df = spark.read.text(str(tmp_path / "date=*" / "annee=*" / "*.json"), wholetext=True).select(
        F.col("_metadata.file_path").alias("file_path"), F.col("value").alias("raw_json")
    )
    meta = extract_bronze_file_metadata(df)
    assert "input_file_name" not in meta._jdf.queryExecution().analyzed().toString()
    ligne = meta.collect()[0]
    assert (ligne.localite_code, ligne.annee, str(ligne.date_ingestion)) == ("dakar", 2026, "2026-12-15")
