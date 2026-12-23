"""B2 – Job PySpark bronze -> silver : chargement HDFS, typage, dédoublonnage,
pseudonymisation (loi 2008-12), MERGE idempotent et quarantaine des rejets.
"""
from __future__ import annotations

import argparse
import os
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType, TimestampType

from common.settings import adapt_sql, configure_spark, datalake_path, table
from spark.batch.lakehouse_ddl import ensure_lakehouse_tables
from spark.batch.transformations import deduplicate, pseudonymize, split_valid_rejected, to_quarantine
from spark.streaming.transforms import KAFKA_EVENT_SCHEMA, SILVER_CAPTEURS_COLUMNS

REQUIRED_METEO_COLS = ["ts_event", "region", "localite_code", "temperature_c"]
REQUIRED_CAPTEUR_COLS = [
    "event_id",
    "ts_event",
    "region",
    "localite_code",
    "parcelle_id",
    "agriculteur_id",
    "temperature_c",
]

OPENMETEO_RAW_SCHEMA = StructType([
    StructField(
        "hourly",
        StructType([
            StructField("time", ArrayType(StringType()), True),
            StructField("temperature_2m", ArrayType(DoubleType()), True),
            StructField("relative_humidity_2m", ArrayType(DoubleType()), True),
            StructField("precipitation", ArrayType(DoubleType()), True),
            StructField("wind_speed_10m", ArrayType(DoubleType()), True),
            StructField("et0_fao_evapotranspiration", ArrayType(DoubleType()), True),
            StructField("soil_moisture_0_to_7cm", ArrayType(DoubleType()), True),
        ]),
        True,
    )
])


def get_hash_salt(explicit_salt: str | None = None) -> str:
    """Lit HASH_SALT depuis l'environnement (.env) sans valeur par défaut."""
    salt = explicit_salt if explicit_salt is not None else os.environ.get("HASH_SALT", "")
    if not salt or not salt.strip():
        raise RuntimeError(
            "Variable d'environnement HASH_SALT absente ou vide : "
            "définir HASH_SALT dans .env avant de lancer bronze -> silver."
        )
    return salt


def _apply_bounds_validation(df: DataFrame, check_soil: bool = False) -> tuple[DataFrame, DataFrame]:
    """Isole les lignes dont les valeurs physiques sont hors bornes."""
    cond_temp = (F.col("temperature_c") < -10.0) | (F.col("temperature_c") > 65.0)
    cond_hum = (
        F.col("humidite_air_pct").isNotNull()
        & ((F.col("humidite_air_pct") < 0.0) | (F.col("humidite_air_pct") > 100.0))
    )
    cond_pluie = F.col("precipitation_mm").isNotNull() & (F.col("precipitation_mm") < 0.0)
    cond_vent = F.col("vent_kmh").isNotNull() & (F.col("vent_kmh") < 0.0)

    motif = (
        F.when(cond_temp, F.lit("temperature_c hors bornes [-10, 65]"))
        .when(cond_hum, F.lit("humidite_air_pct hors bornes [0, 100]"))
        .when(cond_pluie, F.lit("precipitation_mm négative"))
        .when(cond_vent, F.lit("vent_kmh négatif"))
    )
    if check_soil and "humidite_sol_m3m3" in df.columns:
        cond_sol = (
            F.col("humidite_sol_m3m3").isNotNull()
            & ((F.col("humidite_sol_m3m3") < 0.0) | (F.col("humidite_sol_m3m3") > 1.0))
        )
        motif = motif.when(cond_sol, F.lit("humidite_sol_m3m3 hors bornes [0, 1]"))

    tagged = df.withColumn("motif_rejet", motif)
    valid = tagged.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")
    rejected = tagged.filter(F.col("motif_rejet").isNotNull())
    return valid, rejected


def _to_quarantine(df: DataFrame, source_name: str) -> DataFrame:
    """Formate les lignes rejetées pour la table `silver.quarantaine`."""
    return to_quarantine(df, source_name)


def decode_openmeteo_raw_json(df_bronze: DataFrame) -> DataFrame:
    """Décode la colonne texte `raw_json` de `bronze.openmeteo_archive_raw`."""
    return (
        df_bronze.withColumn("parsed", F.from_json(F.col("raw_json"), OPENMETEO_RAW_SCHEMA))
        .select(
            F.col("localite_code"),
            F.col("region"),
            F.col("parsed.hourly").alias("hourly"),
        )
        .filter(F.col("hourly").isNotNull())
    )


def transform_openmeteo_hourly(df_raw: DataFrame) -> DataFrame:
    """Déplie les tableaux horaires d'un JSON Open-Meteo (format A4)."""
    zipped = df_raw.select(
        F.col("localite_code"),
        F.col("region"),
        F.arrays_zip(
            F.col("hourly.time").alias("time"),
            F.col("hourly.temperature_2m").alias("temperature_2m"),
            F.col("hourly.relative_humidity_2m").alias("relative_humidity_2m"),
            F.col("hourly.precipitation").alias("precipitation"),
            F.col("hourly.wind_speed_10m").alias("wind_speed_10m"),
            F.col("hourly.et0_fao_evapotranspiration").alias("et0_fao_evapotranspiration"),
            F.col("hourly.soil_moisture_0_to_7cm").alias("soil_moisture_0_to_7cm"),
        ).alias("points"),
    )
    exploded = zipped.select(
        F.col("localite_code"),
        F.col("region"),
        F.explode("points").alias("pt"),
    )
    return exploded.select(
        F.lit("openmeteo_archive").alias("source"),
        F.col("pt.time").alias("ts_event"),
        F.col("region"),
        F.col("localite_code"),
        F.col("pt.temperature_2m").alias("temperature_c"),
        F.col("pt.relative_humidity_2m").alias("humidite_air_pct"),
        F.col("pt.precipitation").alias("precipitation_mm"),
        F.col("pt.wind_speed_10m").alias("vent_kmh"),
        F.col("pt.et0_fao_evapotranspiration").alias("evapotranspiration_mm"),
        F.col("pt.soil_moisture_0_to_7cm").alias("humidite_sol_m3m3"),
    )


def clean_meteo_silver(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Nettoie, type, dédoublonne et filtre les mesures météo pour silver."""
    typed = (
        df.withColumn("ts_event", F.col("ts_event").cast(TimestampType()))
        .withColumn("region", F.trim(F.col("region").cast("string")))
        .withColumn("localite_code", F.trim(F.col("localite_code").cast("string")))
        .withColumn("source", F.coalesce(F.col("source").cast("string"), F.lit("openmeteo_archive")))
        .withColumn("temperature_c", F.col("temperature_c").cast(DoubleType()))
        .withColumn("humidite_air_pct", F.col("humidite_air_pct").cast(DoubleType()))
        .withColumn("precipitation_mm", F.coalesce(F.col("precipitation_mm").cast(DoubleType()), F.lit(0.0)))
        .withColumn("vent_kmh", F.col("vent_kmh").cast(DoubleType()))
        .withColumn(
            "evapotranspiration_mm",
            F.col("evapotranspiration_mm").cast(DoubleType())
            if "evapotranspiration_mm" in df.columns
            else F.lit(None).cast(DoubleType()),
        )
        .withColumn(
            "humidite_sol_m3m3",
            F.col("humidite_sol_m3m3").cast(DoubleType())
            if "humidite_sol_m3m3" in df.columns
            else F.lit(None).cast(DoubleType()),
        )
    )
    for key_col in ["region", "localite_code"]:
        typed = typed.withColumn(
            key_col, F.when(F.col(key_col) == "", F.lit(None)).otherwise(F.col(key_col))
        )

    valid_req, rej_req = split_valid_rejected(typed, REQUIRED_METEO_COLS)
    valid_bounds, rej_bounds = _apply_bounds_validation(valid_req, check_soil=True)

    deduped = deduplicate(valid_bounds, ["localite_code", "ts_event", "source"])
    silver = deduped.withColumn(
        "mesure_id",
        F.sha2(F.concat_ws("|", F.col("source"), F.col("localite_code"), F.col("ts_event").cast("string")), 256),
    ).withColumn("processed_at", F.current_timestamp())

    quarantine = _to_quarantine(rej_req, "meteo").unionByName(_to_quarantine(rej_bounds, "meteo"))
    return silver, quarantine


def clean_capteurs_silver(df: DataFrame, salt: str) -> tuple[DataFrame, DataFrame]:
    """Nettoie les mesures capteurs, pseudonymise agriculteur_id (loi 2008-12) et isole les rejets."""
    typed = (
        df.withColumn("event_id", F.trim(F.col("event_id").cast("string")))
        .withColumn("source", F.coalesce(F.col("source").cast("string"), F.lit("capteur_simule")))
        .withColumn("ts_event", F.col("ts_event").cast(TimestampType()))
        .withColumn("region", F.trim(F.col("region").cast("string")))
        .withColumn("localite_code", F.trim(F.col("localite_code").cast("string")))
        .withColumn("parcelle_id", F.trim(F.col("parcelle_id").cast("string")))
        .withColumn("agriculteur_id", F.trim(F.col("agriculteur_id").cast("string")))
        .withColumn("culture", F.coalesce(F.trim(F.col("culture").cast("string")), F.lit("inconnue")))
        .withColumn("temperature_c", F.col("temperature_c").cast(DoubleType()))
        .withColumn("humidite_air_pct", F.col("humidite_air_pct").cast(DoubleType()))
        .withColumn("humidite_sol_m3m3", F.col("humidite_sol_m3m3").cast(DoubleType()))
        .withColumn("precipitation_mm", F.coalesce(F.col("precipitation_mm").cast(DoubleType()), F.lit(0.0)))
        .withColumn("vent_kmh", F.col("vent_kmh").cast(DoubleType()))
    )
    for key_col in ["event_id", "region", "localite_code", "parcelle_id", "agriculteur_id"]:
        typed = typed.withColumn(
            key_col, F.when(F.col(key_col) == "", F.lit(None)).otherwise(F.col(key_col))
        )

    valid_req, rej_req = split_valid_rejected(typed, REQUIRED_CAPTEUR_COLS)
    valid_bounds, rej_bounds = _apply_bounds_validation(valid_req, check_soil=True)

    deduped = deduplicate(valid_bounds, ["event_id"])
    pseudo = pseudonymize(deduped, "agriculteur_id", salt).withColumn(
        "processed_at", F.current_timestamp()
    )

    quarantine = _to_quarantine(rej_req, "capteur").unionByName(_to_quarantine(rej_bounds, "capteur"))
    return pseudo, quarantine


# Arborescence imposée : <datalake>/bronze/<source>/date=AAAA-MM-JJ/ (jour d'ingestion),
# avec <datalake> = /datalake en local et /datalake/g5 sur le serveur UASZ (DATALAKE_DIR).
BRONZE_OPENMETEO_ROOT = datalake_path("bronze", "openmeteo_archive")
BRONZE_OPENMETEO_GLOB = f"{BRONZE_OPENMETEO_ROOT}/date=*/annee=*/*.json"
LOCALITES_PATH = datalake_path("ref", "localites.csv")


def bronze_glob_for_date(date_ingestion: str | None) -> str:
    """Dossier d'un seul jour d'ingestion (run Airflow), ou tous les jours si date_ingestion est None."""
    if date_ingestion is None:
        return BRONZE_OPENMETEO_GLOB
    return f"{BRONZE_OPENMETEO_ROOT}/date={date_ingestion}/annee=*/*.json"


def extract_bronze_file_metadata(df_files: DataFrame) -> DataFrame:
    """Lit le jour d'ingestion, l'année et la localité dans le chemin du fichier brut."""
    return (
        df_files.withColumn(
            "date_ingestion", F.to_date(F.regexp_extract(F.col("file_path"), r"date=(\d{4}-\d{2}-\d{2})", 1))
        )
        .withColumn("annee", F.regexp_extract(F.col("file_path"), r"annee=(\d{4})", 1).cast("int"))
        .withColumn("localite_code", F.regexp_extract(F.col("file_path"), r"/([^/]+)\.json$", 1))
    )


def keep_latest_ingestion(df: DataFrame) -> DataFrame:
    """Une même année d'une localité peut être déposée plusieurs jours (année en cours) :
    on ne garde que le dépôt le plus récent, pour un MERGE sans doublon."""
    fenetre = Window.partitionBy("annee", "localite_code").orderBy(F.col("date_ingestion").desc_nulls_last())
    return df.withColumn("_rang", F.row_number().over(fenetre)).filter(F.col("_rang") == 1).drop("_rang")


def load_openmeteo_hdfs_to_bronze(
    spark: SparkSession,
    hdfs_glob: str = BRONZE_OPENMETEO_GLOB,
    localites_path: str = LOCALITES_PATH,
) -> None:
    """Charge les fichiers JSON bruts depuis HDFS dans `bronze.openmeteo_archive_raw`."""
    try:
        df_files = spark.read.text(hdfs_glob, wholetext=True).select(
            # _metadata.file_path et non input_file_name() : ce dernier est non déterministe,
            # et Iceberg refuse un MERGE dont la condition (annee, localite_code) en dépend.
            F.col("_metadata.file_path").alias("file_path"),
            F.col("value").alias("raw_json"),
        )
    except AnalysisException as exc:
        if "Path does not exist" not in str(exc):
            raise
        # Rien de déposé ce jour-là (relance d'une date passée, années déjà complètes) : pas d'erreur.
        print(f"[bronze] aucun fichier pour {hdfs_glob} : chargement bronze ignoré")
        return
    df_meta = (
        keep_latest_ingestion(extract_bronze_file_metadata(df_files))
        .withColumn("parsed_coords", F.from_json(F.col("raw_json"), "latitude DOUBLE, longitude DOUBLE"))
        .withColumn("latitude", F.col("parsed_coords.latitude"))
        .withColumn("longitude", F.col("parsed_coords.longitude"))
        .drop("file_path", "parsed_coords", "date_ingestion")
    )
    df_loc = spark.read.option("header", "true").csv(localites_path).select(
        F.col("code").alias("localite_code"), F.col("region")
    )
    df_bronze = df_meta.join(df_loc, on="localite_code", how="left").withColumn(
        "ingested_at", F.current_timestamp()
    )
    df_bronze.createOrReplaceTempView("tmp_bronze_openmeteo")
    spark.sql(adapt_sql("""
        MERGE INTO lakehouse.bronze.openmeteo_archive_raw AS t
        USING tmp_bronze_openmeteo AS s
        ON t.annee = s.annee AND t.localite_code = s.localite_code
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """))


def run_bronze_to_silver(
    spark: SparkSession,
    salt: str | None = None,
    hdfs_glob: str = BRONZE_OPENMETEO_GLOB,
    localites_path: str = LOCALITES_PATH,
    load_hdfs: bool = True,
) -> None:
    """Exécution cluster : charge HDFS -> bronze, puis MERGE idempotent vers silver + quarantaine."""
    # Début du run, à l'horloge de Spark : le MERGE bronze ci-dessous date les lignes qu'il touche
    # (ingested_at). Sans ce filtre, chaque run retraiterait tout l'historique (35 ans x 46 localités)
    # et ajouterait à nouveau les mêmes rejets en quarantaine.
    debut_run = spark.sql("SELECT current_timestamp() AS t").first()["t"]

    if load_hdfs:
        load_openmeteo_hdfs_to_bronze(spark, hdfs_glob=hdfs_glob, localites_path=localites_path)

    if spark.catalog.tableExists(table("bronze", "openmeteo_archive_raw")):
        df_bronze_meteo = spark.table(table("bronze", "openmeteo_archive_raw"))
        if load_hdfs:  # --skip-hdfs-load : retraitement complet volontaire du bronze
            df_bronze_meteo = df_bronze_meteo.filter(F.col("ingested_at") >= F.lit(debut_run))
        df_decoded = decode_openmeteo_raw_json(df_bronze_meteo)
        df_hourly = transform_openmeteo_hourly(df_decoded)
        df_silver_m, df_q_m = clean_meteo_silver(df_hourly)

        df_silver_m.createOrReplaceTempView("tmp_silver_meteo")
        spark.sql(adapt_sql("""
            MERGE INTO lakehouse.silver.mesures_meteo AS t
            USING tmp_silver_meteo AS s
            ON t.mesure_id = s.mesure_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """))
        df_q_m.writeTo(table("silver", "quarantaine")).append()

    hash_salt = salt if salt is not None else os.environ.get("HASH_SALT", "")
    if not hash_salt.strip():
        # Les tâches Airflow du serveur partagé ne reçoivent pas forcément le sel : sans lui, on
        # saute seulement le rattrapage des capteurs (le streaming les écrit déjà en silver).
        print("[silver] HASH_SALT absent : rattrapage des capteurs depuis bronze ignoré")
    elif spark.catalog.tableExists(table("bronze", "kafka_evenements_raw")):
        # Rattrapage du streaming sur les 2 derniers jours : MERGE idempotent par event_id.
        # Les rejets du flux sont déjà en quarantaine (écrits par le streaming) : pas de doublon ici.
        df_kafka = spark.table(table("bronze", "kafka_evenements_raw")).filter(
            F.col("kafka_ts") >= F.date_sub(F.current_date(), 2)
        )
        df_parsed = df_kafka.select(
            F.from_json(F.col("raw_value"), KAFKA_EVENT_SCHEMA).alias("e")
        ).select("e.*")
        df_cap = df_parsed.filter(F.col("type") == "capteur")
        df_silver_c, _rejets_deja_en_quarantaine = clean_capteurs_silver(df_cap, salt=hash_salt)

        # MERGE ... SET * exige exactement les colonnes de la table (sql/01) : pas de type, ts_emission...
        df_silver_c.select(*SILVER_CAPTEURS_COLUMNS, "processed_at").createOrReplaceTempView("tmp_silver_capteurs")
        spark.sql(adapt_sql("""
            MERGE INTO lakehouse.silver.mesures_capteurs AS t
            USING tmp_silver_capteurs AS s
            ON t.event_id = s.event_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Job PySpark bronze -> silver")
    parser.add_argument("--salt", default=None, help="Optionnel : surcharge HASH_SALT")
    parser.add_argument("--skip-hdfs-load", action="store_true")
    parser.add_argument("--date", default=None,
                        help="jour d'ingestion AAAA-MM-JJ à charger (par défaut : tous les dossiers date=*)")
    args = parser.parse_args()
    spark_session = SparkSession.builder.appName("datapulse-bronze-to-silver").getOrCreate()
    configure_spark(spark_session)
    try:
        # Plateforme neuve : crée les namespaces et tables Iceberg s'ils n'existent pas encore.
        ensure_lakehouse_tables(spark_session)
        run_bronze_to_silver(
            spark_session,
            salt=args.salt,
            hdfs_glob=bronze_glob_for_date(args.date),
            load_hdfs=not args.skip_hdfs_load,
        )
    finally:
        spark_session.stop()
