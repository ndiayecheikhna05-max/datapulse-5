"""C2 – Transformations pures pour Spark Structured Streaming.

Fonctions sans dépendance Kafka/HDFS afin de pouvoir les tester avec pytest.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from spark.batch.transformations import pseudonymize, to_quarantine

KAFKA_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("type", StringType(), True),
    StructField("source", StringType(), True),
    StructField("ts_event", StringType(), True),
    StructField("ts_emission", StringType(), True),
    StructField("region", StringType(), True),
    StructField("localite_code", StringType(), True),
    StructField("parcelle_id", StringType(), True),
    StructField("agriculteur_id", StringType(), True),
    StructField("culture", StringType(), True),
    StructField("temperature_c", DoubleType(), True),
    StructField("humidite_air_pct", DoubleType(), True),
    StructField("humidite_sol_m3m3", DoubleType(), True),
    StructField("precipitation_mm", DoubleType(), True),
    StructField("vent_kmh", DoubleType(), True),
])


def to_bronze_raw(raw_df: DataFrame) -> DataFrame:
    """Étape 2.3 – Message Kafka tel quel, pour l'archive `bronze.kafka_evenements_raw`.

    Aucune transformation de la valeur : le JSON brut est gardé en texte, avec sa position
    dans Kafka (topic, partition, offset) pour pouvoir rejouer ou auditer le flux.
    """
    return raw_df.select(
        F.col("topic"),
        F.col("partition").cast("int").alias("partition_id"),
        F.col("offset").cast("long").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("key").cast("string").alias("message_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.current_timestamp().alias("ingested_at"),
    )


def parse_kafka_events(raw_df: DataFrame) -> DataFrame:
    """Parse la colonne binaire `value` de Kafka en colonnes typées."""
    parsed = (
        raw_df.select(F.from_json(F.col("value").cast("string"), KAFKA_EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("ts_event", F.to_timestamp("ts_event"))
    )
    return parsed


def validate_and_pseudonymize(df: DataFrame, salt: str) -> tuple[DataFrame, DataFrame]:
    """Sépare les événements valides des anomalies (quarantaine) et pseudonymise `agriculteur_id`."""
    motif = (
        F.when(F.col("event_id").isNull(), F.lit("event_id manquant"))
        .when(F.col("ts_event").isNull(), F.lit("ts_event manquant"))
        .when(F.col("region").isNull(), F.lit("region manquant"))
        .when(F.col("localite_code").isNull(), F.lit("localite_code manquant"))
        .when(F.col("temperature_c").isNull(), F.lit("temperature_c manquant"))
        .when((F.col("temperature_c") < -10.0) | (F.col("temperature_c") > 60.0), F.lit("temperature_c hors bornes"))
        .when(
            F.col("humidite_sol_m3m3").isNotNull()
            & ((F.col("humidite_sol_m3m3") < 0.0) | (F.col("humidite_sol_m3m3") > 1.0)),
            F.lit("humidite_sol_m3m3 hors bornes"),
        )
        .when(
            F.col("humidite_air_pct").isNotNull()
            & ((F.col("humidite_air_pct") < 0.0) | (F.col("humidite_air_pct") > 100.0)),
            F.lit("humidite_air_pct hors bornes"),
        )
        .when(
            F.col("precipitation_mm").isNotNull() & (F.col("precipitation_mm") < 0.0),
            F.lit("precipitation_mm negatif"),
        )
        .otherwise(F.lit(None).cast("string"))
    )

    tagged = df.withColumn("motif_rejet", motif)
    valid = tagged.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")
    valid = pseudonymize(valid, "agriculteur_id", salt)
    rejected = tagged.filter(F.col("motif_rejet").isNotNull())
    return valid, rejected


# Colonnes de `lakehouse.silver.mesures_capteurs` (sql/01_ddl_iceberg.sql), dans l'ordre.
SILVER_CAPTEURS_COLUMNS = [
    "event_id", "source", "ts_event", "region", "localite_code", "parcelle_id", "agriculteur_id",
    "culture", "temperature_c", "humidite_air_pct", "humidite_sol_m3m3", "precipitation_mm", "vent_kmh",
]


def to_silver_capteurs(valid_df: DataFrame) -> DataFrame:
    """Met les capteurs valides au schéma de silver.mesures_capteurs (même table que le batch)."""
    capteurs = valid_df.filter(F.col("type") == TYPE_CAPTEUR)  # les prévisions ne sont pas des mesures
    return capteurs.select(*SILVER_CAPTEURS_COLUMNS).withColumn("processed_at", F.current_timestamp())


def to_quarantine_streaming(rejected_df: DataFrame) -> DataFrame:
    """Rejets du flux au format unique de silver.quarantaine (comme le batch)."""
    return to_quarantine(rejected_df, "kafka_evenements")


TYPE_PREVISION = "prevision"
TYPE_CAPTEUR = "capteur"
SEUIL_SECHERESSE_M3M3 = 0.12


def _derniere_valeur_prevision(col: str):
    """Dernière valeur de `col` issue des prévisions Open-Meteo dans la fenêtre.

    max() sur une structure (ts_event, valeur) renvoie la ligne la plus récente ; les lignes
    qui ne sont pas des prévisions donnent NULL et sont ignorées.
    """
    est_prevision = F.col("type") == TYPE_PREVISION
    return F.max(F.when(est_prevision, F.struct(F.col("ts_event"), F.col(col).alias("v"))))


def compute_windowed_indicators(
    valid_df: DataFrame,
    watermark: str = "20 minutes",
    window_duration: str = "1 hour",
    slide_duration: str = "15 minutes",
) -> DataFrame:
    """C2 – Indicateurs temps réel par région, sur une fenêtre glissante d'1 h (pas de 15 min).

    Chaque mesure vient d'une seule source, pour ne jamais mélanger réel et simulé :
      - température et pluie : prévisions Open-Meteo (`type = "prevision"`, toutes les 15 min) ;
      - humidité du sol et alertes sécheresse : capteurs de parcelles simulés (`type = "capteur"`).

    Indicateurs (numérotation de la fiche de cadrage v2) :
      1. `temp_actuelle_c`        : dernière température Open-Meteo de la fenêtre ;
      2. `temp_max_1h_c`          : température maximale Open-Meteo sur l'heure ;
      3. `pluie_1h_mm`            : pluie cumulée sur l'heure (4 relevés de 15 min) ;
      4. `humidite_sol_moyenne`   : humidité du sol moyenne des parcelles ;
      5. `nb_alertes_secheresse`  : nombre de parcelles distinctes sous 0,12 m³/m³.
    `nb_evenements` est une mesure technique (débit), utilisée par verify.sh, pas un indicateur.
    """
    est_prevision = F.col("type") == TYPE_PREVISION
    est_capteur = F.col("type") == TYPE_CAPTEUR
    derniere_temp = _derniere_valeur_prevision("temperature_c")
    derniere_hum_air = _derniere_valeur_prevision("humidite_air_pct")
    return (
        valid_df.withWatermark("ts_event", watermark)
        .groupBy(F.window("ts_event", window_duration, slide_duration).alias("fenetre"), F.col("region"))
        .agg(
            derniere_temp.alias("_derniere_temp"),
            derniere_hum_air.alias("_derniere_hum_air"),
            F.round(F.max(F.when(est_prevision, F.col("temperature_c"))), 2).alias("temp_max_1h_c"),
            F.round(F.sum(F.when(est_prevision, F.col("precipitation_mm"))), 2).alias("pluie_1h_mm"),
            F.round(F.avg(F.when(est_capteur, F.col("humidite_sol_m3m3"))), 3).alias("humidite_sol_moyenne"),
            F.approx_count_distinct(
                F.when(est_capteur & (F.col("humidite_sol_m3m3") < SEUIL_SECHERESSE_M3M3), F.col("parcelle_id"))
            ).alias("nb_alertes_secheresse"),
            F.count("*").alias("nb_evenements"),
        )
        .select(
            F.col("fenetre.start").alias("window_start"),
            F.col("fenetre.end").alias("window_end"),
            "region",
            F.col("_derniere_temp.ts_event").alias("ts_derniere_prevision"),
            F.round(F.col("_derniere_temp.v"), 2).alias("temp_actuelle_c"),
            "temp_max_1h_c",
            "pluie_1h_mm",
            F.round(F.col("_derniere_hum_air.v"), 1).alias("humidite_air_actuelle_pct"),
            "humidite_sol_moyenne",
            F.col("nb_alertes_secheresse").cast("long").alias("nb_alertes_secheresse"),
            "nb_evenements",
            F.current_timestamp().alias("computed_at"),
        )
    )


def compute_historical_baselines(hist_df: DataFrame) -> DataFrame:
    """C3 – Normales historiques ERA5 (depuis 1990) par (région, mois, heure UTC).

    Seules des grandeurs réellement mesurées par Open-Meteo sont comparées : température de l'air
    et humidité relative de l'air. L'humidité du sol des capteurs simulés n'est pas comparée à ERA5.
    """
    return (
        hist_df.withColumn("mois", F.month("ts_event"))
        .withColumn("heure", F.hour("ts_event"))
        .groupBy("region", "mois", "heure")
        .agg(
            F.round(F.avg("temperature_c"), 2).alias("temp_hist_moyenne_c"),
            F.round(F.avg("humidite_air_pct"), 1).alias("humidite_air_hist_moyenne_pct"),
        )
    )


def enrich_with_historical_indicators(
    stream_indicators_df: DataFrame,
    baselines_df: DataFrame,
) -> DataFrame:
    """C3 – Croise les mesures Open-Meteo en direct avec les normales ERA5 (flux x historique).

    Indicateurs croisés (fiche de cadrage v2) :
      6. `ecart_temp_historique_c` : température actuelle - normale (même région, mois, heure) ;
      7. `ecart_humidite_air_historique_pct` : humidité de l'air actuelle - normale.
    La référence est l'heure de la dernière prévision reçue dans la fenêtre.
    """
    avec_cles = stream_indicators_df.withColumn("mois", F.month("ts_derniere_prevision")).withColumn(
        "heure", F.hour("ts_derniere_prevision")
    )
    joint = avec_cles.join(F.broadcast(baselines_df), on=["region", "mois", "heure"], how="left")
    ecart_temp = F.round(F.col("temp_actuelle_c") - F.col("temp_hist_moyenne_c"), 2)
    ecart_hum = F.round(F.col("humidite_air_actuelle_pct") - F.col("humidite_air_hist_moyenne_pct"), 1)

    statut = (
        F.when(ecart_temp.isNull() & ecart_hum.isNull(), F.lit("reference_indisponible"))
        .when((ecart_temp >= 2.0) & (ecart_hum <= -10.0), F.lit("chaud_et_sec"))
        .when(ecart_temp >= 2.0, F.lit("exces_thermique"))
        .when(ecart_hum <= -10.0, F.lit("air_plus_sec"))
        .when(ecart_temp <= -2.0, F.lit("plus_frais"))
        .otherwise(F.lit("normal"))
    )

    return (
        joint.withColumn("ecart_temp_historique_c", ecart_temp)
        .withColumn("ecart_humidite_air_historique_pct", ecart_hum)
        .withColumn("statut_anomalie_climatique", statut)
        .drop("mois", "heure")
    )


# Colonnes de gold.indicateurs_temps_reel, dans l'ordre (utilisées par le job et les tests).
GOLD_TEMPS_REEL_COLUMNS = [
    ("window_start", "TIMESTAMP"),
    ("window_end", "TIMESTAMP"),
    ("region", "STRING"),
    ("ts_derniere_prevision", "TIMESTAMP"),
    ("temp_actuelle_c", "DOUBLE"),
    ("temp_max_1h_c", "DOUBLE"),
    ("pluie_1h_mm", "DOUBLE"),
    ("humidite_air_actuelle_pct", "DOUBLE"),
    ("humidite_sol_moyenne", "DOUBLE"),
    ("nb_alertes_secheresse", "BIGINT"),
    ("nb_evenements", "BIGINT"),
    ("temp_hist_moyenne_c", "DOUBLE"),
    ("humidite_air_hist_moyenne_pct", "DOUBLE"),
    ("ecart_temp_historique_c", "DOUBLE"),
    ("ecart_humidite_air_historique_pct", "DOUBLE"),
    ("statut_anomalie_climatique", "STRING"),
    ("computed_at", "TIMESTAMP"),
]
