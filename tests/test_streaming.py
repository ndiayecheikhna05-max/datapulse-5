import json

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import functions as F

from spark.streaming.transforms import (
    compute_historical_baselines,
    compute_windowed_indicators,
    enrich_with_historical_indicators,
    parse_kafka_events,
    to_bronze_raw,
    validate_and_pseudonymize,
)


def test_parse_et_validation_separent_anomalies_et_pseudonymisent(spark):
    events = [
        {
            "event_id": "e1",
            "type": "capteur",
            "source": "capteur_simule",
            "ts_event": "2026-12-04T15:01:00.000Z",
            "ts_emission": None,
            "region": "Dakar",
            "localite_code": "dakar",
            "parcelle_id": "PARC-0001",
            "agriculteur_id": "AGR-00001",
            "culture": "arachide",
            "temperature_c": 29.5,
            "humidite_air_pct": 65.0,
            "humidite_sol_m3m3": 0.22,
            "precipitation_mm": 0.0,
            "vent_kmh": 12.0,
        },
        {
            "event_id": "e2",
            "type": "capteur",
            "source": "capteur_simule",
            "ts_event": "2026-12-04T15:02:00.000Z",
            "ts_emission": None,
            "region": "Fatick",
            "localite_code": "fatick",
            "parcelle_id": "PARC-0002",
            "agriculteur_id": "AGR-00002",
            "culture": "mil",
            "temperature_c": 31.0,
            "humidite_air_pct": 50.0,
            "humidite_sol_m3m3": -1.0,  # hors bornes -> quarantaine
            "precipitation_mm": 0.0,
            "vent_kmh": 10.0,
        },
        {
            "event_id": "e3",
            "type": "capteur",
            "source": "capteur_simule",
            "ts_event": "2026-12-04T15:03:00.000Z",
            "ts_emission": None,
            "region": None,  # region manquante -> quarantaine
            "localite_code": "kaolack",
            "parcelle_id": "PARC-0003",
            "agriculteur_id": "AGR-00003",
            "culture": "riz",
            "temperature_c": 30.0,
            "humidite_air_pct": 55.0,
            "humidite_sol_m3m3": 0.25,
            "precipitation_mm": 1.2,
            "vent_kmh": 8.0,
        },
    ]
    raw_df = spark.createDataFrame([(json.dumps(e),) for e in events], ["value"])
    parsed = parse_kafka_events(raw_df)
    valid, rejected = validate_and_pseudonymize(parsed, salt="test-salt")

    valid_rows = valid.collect()
    assert len(valid_rows) == 1
    assert valid_rows[0].event_id == "e1"
    assert valid_rows[0].agriculteur_id != "AGR-00001"
    assert len(valid_rows[0].agriculteur_id) == 64

    motifs = sorted(r.motif_rejet for r in rejected.collect())
    assert motifs == ["humidite_sol_m3m3 hors bornes", "region manquant"]


def _evt(event_id, type_, ts, region="Ziguinchor", **valeurs):
    base = {
        "event_id": event_id,
        "type": type_,
        "source": "open-meteo-forecast" if type_ == "prevision" else "capteur_simule",
        "ts_event": ts,
        "ts_emission": None,
        "region": region,
        "localite_code": region.lower(),
        "parcelle_id": None,
        "agriculteur_id": None,
        "culture": None,
        "temperature_c": 30.0,
        "humidite_air_pct": 50.0,
        "humidite_sol_m3m3": None,
        "precipitation_mm": 0.0,
        "vent_kmh": 10.0,
    }
    base.update(valeurs)
    return base


def _indicateurs(spark, events):
    raw_df = spark.createDataFrame([(json.dumps(e),) for e in events], ["value"])
    valid, _ = validate_and_pseudonymize(parse_kafka_events(raw_df), salt="test-salt")
    return compute_windowed_indicators(valid)


def _fenetre(rows, debut):
    return next(r for r in rows if r.window_start.strftime("%H:%M") == debut)


def test_indicateurs_temps_reel_separent_open_meteo_et_capteurs(spark):
    events = [
        # Prévisions Open-Meteo : seules sources de la température et de la pluie.
        _evt("p1", "prevision", "2026-12-04T15:00:00.000Z", temperature_c=33.0, precipitation_mm=0.5, humidite_air_pct=40.0),
        _evt("p2", "prevision", "2026-12-04T15:15:00.000Z", temperature_c=35.0, precipitation_mm=1.0, humidite_air_pct=35.0),
        _evt("p3", "prevision", "2026-12-04T15:30:00.000Z", temperature_c=34.0, precipitation_mm=0.0, humidite_air_pct=38.0),
        # Capteurs simulés : leur température (60 °C) et leur pluie ne doivent jamais être utilisées.
        _evt("c1", "capteur", "2026-12-04T15:20:00.000Z", parcelle_id="PARC-1", agriculteur_id="AGR-1",
             temperature_c=59.0, precipitation_mm=50.0, humidite_sol_m3m3=0.10),
        _evt("c2", "capteur", "2026-12-04T15:25:00.000Z", parcelle_id="PARC-1", agriculteur_id="AGR-1",
             temperature_c=59.0, precipitation_mm=50.0, humidite_sol_m3m3=0.08),
        _evt("c3", "capteur", "2026-12-04T15:35:00.000Z", parcelle_id="PARC-2", agriculteur_id="AGR-2",
             temperature_c=59.0, precipitation_mm=50.0, humidite_sol_m3m3=0.20),
    ]
    rows = _indicateurs(spark, events).collect()
    # Fenêtre glissante d'1 h, pas de 15 min : la fenêtre 15:00-16:00 contient tous les événements.
    row = _fenetre(rows, "15:00")
    assert row.region == "Ziguinchor"
    assert row.temp_actuelle_c == 34.0          # dernière prévision (15:30)
    assert row.temp_max_1h_c == 35.0            # jamais les 59 °C des capteurs
    assert row.pluie_1h_mm == 1.5               # jamais les 50 mm des capteurs
    assert row.humidite_air_actuelle_pct == 38.0
    assert row.humidite_sol_moyenne == round((0.10 + 0.08 + 0.20) / 3, 3)
    assert row.nb_alertes_secheresse == 1       # PARC-1 compté une seule fois
    assert row.nb_evenements == 6
    assert row.ts_derniere_prevision.strftime("%H:%M") == "15:30"


def test_fenetre_sans_prevision_donne_temperature_nulle(spark):
    events = [
        _evt("c1", "capteur", "2026-12-04T15:05:00.000Z", parcelle_id="PARC-1", agriculteur_id="AGR-1",
             temperature_c=59.0, humidite_sol_m3m3=0.30),
    ]
    row = _fenetre(_indicateurs(spark, events).collect(), "15:00")
    assert row.temp_actuelle_c is None
    assert row.temp_max_1h_c is None
    assert row.humidite_sol_moyenne == 0.3
    assert row.nb_alertes_secheresse == 0


def test_indicateurs_croises_open_meteo_x_normales_era5(spark):
    hist_rows = [
        ("Ziguinchor", "2020-12-04 15:00:00", 30.0, 50.0),
        ("Ziguinchor", "2021-12-10 15:00:00", 30.0, 50.0),
        ("Ziguinchor", "2021-12-10 09:00:00", 20.0, 90.0),  # autre heure : ignorée
    ]
    hist_df = (
        spark.createDataFrame(hist_rows, ["region", "ts_str", "temperature_c", "humidite_air_pct"])
        .withColumn("ts_event", F.to_timestamp("ts_str"))
        .drop("ts_str")
    )
    baselines = compute_historical_baselines(hist_df)

    events = [
        _evt("p1", "prevision", "2026-12-04T15:15:00.000Z", temperature_c=34.0, humidite_air_pct=35.0),
        _evt("c1", "capteur", "2026-12-04T15:20:00.000Z", parcelle_id="PARC-1", agriculteur_id="AGR-1",
             temperature_c=59.0, humidite_sol_m3m3=0.05),
    ]
    ind = _indicateurs(spark, events)
    rows = enrich_with_historical_indicators(ind, baselines).collect()
    row = _fenetre(rows, "15:00")

    assert row.temp_hist_moyenne_c == 30.0
    assert row.ecart_temp_historique_c == 4.0                 # 34 (Open-Meteo) - 30 (ERA5)
    assert row.humidite_air_hist_moyenne_pct == 50.0
    assert row.ecart_humidite_air_historique_pct == -15.0
    assert row.statut_anomalie_climatique == "chaud_et_sec"
    assert "ecart_humidite_sol_historique" not in row.asDict()  # plus de croisement avec le simulé


def test_archive_bronze_garde_le_message_kafka_tel_quel(spark):
    from datetime import datetime

    valeur = json.dumps({"event_id": "e1", "type": "capteur", "region": "Kolda"})
    raw_df = spark.createDataFrame(
        [("evenements", 2, 41, datetime(2026, 12, 12, 10, 0), bytearray(b"Kolda"), bytearray(valeur.encode()))],
        "topic STRING, partition INT, offset LONG, timestamp TIMESTAMP, key BINARY, value BINARY",
    )
    row = to_bronze_raw(raw_df).collect()[0]
    assert (row.topic, row.partition_id, row.kafka_offset) == ("evenements", 2, 41)
    assert row.message_key == "Kolda"
    assert row.raw_value == valeur  # aucune transformation du JSON brut
    assert row.kafka_ts == datetime(2026, 12, 12, 10, 0)
    assert row.ingested_at is not None


def test_flux_ecrit_silver_et_quarantaine_au_meme_schema_que_le_batch(spark):
    """Le streaming et le batch écrivent les mêmes tables silver : mêmes colonnes (sql/01)."""
    from spark.streaming.transforms import (
        SILVER_CAPTEURS_COLUMNS,
        to_quarantine_streaming,
        to_silver_capteurs,
    )

    base = {
        "event_id": "e1", "type": "capteur", "source": "capteur_simule",
        "ts_event": "2026-12-04T15:01:00.000Z", "ts_emission": None, "region": "Dakar",
        "localite_code": "dakar", "parcelle_id": "P1", "agriculteur_id": "AGR-1",
        "culture": "mil", "temperature_c": 30.0, "humidite_air_pct": 60.0,
        "humidite_sol_m3m3": 0.2, "precipitation_mm": 0.0, "vent_kmh": 10.0,
    }
    prevision = dict(base, event_id="e2", type="prevision")
    rejet = dict(base, event_id="e3", humidite_sol_m3m3=-1.0)
    raw = spark.createDataFrame([(json.dumps(e),) for e in (base, prevision, rejet)], ["value"])
    valid, rejected = validate_and_pseudonymize(parse_kafka_events(raw), "sel")

    silver = to_silver_capteurs(valid)
    assert silver.columns == SILVER_CAPTEURS_COLUMNS + ["processed_at"]
    assert [r.event_id for r in silver.collect()] == ["e1"]  # la prévision n'est pas une mesure

    quarantaine = to_quarantine_streaming(rejected)
    assert quarantaine.columns == ["source", "raw_payload", "motif_rejet", "rejected_at"]
    ligne = quarantaine.collect()[0]
    assert ligne.source == "kafka_evenements" and "e3" in ligne.raw_payload
