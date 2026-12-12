"""Tests unitaires PySpark pour le job silver -> gold en schéma en étoile (B3)."""
from __future__ import annotations

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F

from spark.batch.silver_to_gold import (
    build_dim_localite,
    build_dim_temps,
    build_dim_variable,
    build_fait_mesure_meteo,
    compute_hivernage_rainfall,
    compute_monthly_indicators,
    compute_normals_1990_2020,
)


def test_schema_en_etoile_et_indicateurs_batch(spark):
    meteo_rows = [
        ("m1", "openmeteo_archive", "2019-08-10T14:00:00Z", "Matam", "matam", 42.5, 45.0, 12.0, 10.0, 5.0, 0.20),
        ("m2", "openmeteo_archive", "2019-08-10T15:00:00Z", "Matam", "matam", 41.0, 48.0, 8.0, 11.0, 4.5, 0.22),
        ("m3", "openmeteo_archive", "2025-02-10T14:00:00Z", "Dakar", "dakar", 25.0, 70.0, 0.0, 15.0, 3.0, 0.15),
    ]
    df_meteo = spark.createDataFrame(
        meteo_rows,
        [
            "mesure_id", "source", "ts_event", "region", "localite_code",
            "temperature_c", "humidite_air_pct", "precipitation_mm", "vent_kmh",
            "evapotranspiration_mm", "humidite_sol_m3m3",
        ],
    ).withColumn("ts_event", F.col("ts_event").cast("timestamp"))

    loc_rows = [
        ("matam", "Matam", "Matam", 15.6559, -13.2554, 1),
        ("dakar", "Dakar", "Dakar", 14.6928, -17.4467, 1),
    ]
    df_loc = spark.createDataFrame(
        loc_rows, ["code", "localite", "region", "latitude", "longitude", "chef_lieu_region"]
    )

    dim_temps = build_dim_temps(df_meteo)
    dim_loc = build_dim_localite(df_loc)
    dim_var = build_dim_variable(spark)
    fait = build_fait_mesure_meteo(df_meteo, dim_temps, dim_loc)

    assert dim_temps.count() == 3
    assert dim_loc.count() == 2
    assert dim_var.count() == 6
    assert fait.count() == 3

    # Vérification saison hivernage (août = True, février = False)
    saisons = {r.mois: r.est_hivernage for r in dim_temps.collect()}
    assert saisons[8] is True
    assert saisons[2] is False

    monthly = compute_monthly_indicators(fait, dim_temps).filter(F.col("region") == "Matam").collect()[0]
    assert monthly.nb_jours_sup_40c == 1
    assert abs(monthly.cumul_pluie_mm - 20.0) < 1e-6

    hiv = compute_hivernage_rainfall(fait, dim_temps).collect()
    assert len(hiv) == 1
    assert hiv[0].region == "Matam"
    assert abs(hiv[0].cumul_pluie_hivernage_mm - 20.0) < 1e-6

    normales = compute_normals_1990_2020(fait, dim_temps, dim_loc)
    # Seules les données 1990-2020 (Matam 2019) entrent dans les normales
    assert normales.count() == 2
    assert all(r.region == "Matam" for r in normales.collect())
