"""C2 – Job Spark Structured Streaming : Kafka -> Iceberg (bronze brut + silver + gold.indicateurs_temps_reel).

Lancement sur le cluster Spark :
  docker compose exec airflow-scheduler spark-submit /opt/datapulse/spark/streaming/streaming_job.py
"""
from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from spark.streaming.transforms import (
    GOLD_TEMPS_REEL_COLUMNS,
    compute_historical_baselines,
    compute_windowed_indicators,
    enrich_with_historical_indicators,
    parse_kafka_events,
    to_bronze_raw,
    validate_and_pseudonymize,
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "evenements")
# Sel de pseudonymisation : lu dans .env, jamais écrit dans le code (vérifié au démarrage).
HASH_SALT = os.getenv("HASH_SALT", "")
CHECKPOINT_BASE = os.getenv("STREAMING_CHECKPOINT_DIR", "hdfs://namenode:8020/checkpoints/streaming")
TRIGGER_INTERVAL = os.getenv("STREAMING_TRIGGER", "30 seconds")


def ensure_tables(spark: SparkSession) -> None:
    """Crée les namespaces et tables Iceberg cibles si absents."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lakehouse.bronze.kafka_evenements_raw (
            topic STRING,
            partition_id INT,
            kafka_offset BIGINT,
            kafka_ts TIMESTAMP,
            message_key STRING,
            raw_value STRING,
            ingested_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(kafka_ts))
    """)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS lakehouse.silver.mesures_capteurs (
            event_id STRING,
            type STRING,
            source STRING,
            ts_event TIMESTAMP,
            ts_emission STRING,
            region STRING,
            localite_code STRING,
            parcelle_id STRING,
            agriculteur_id STRING,
            culture STRING,
            temperature_c DOUBLE,
            humidite_air_pct DOUBLE,
            humidite_sol_m3m3 DOUBLE,
            precipitation_mm DOUBLE,
            vent_kmh DOUBLE
        ) USING iceberg
        PARTITIONED BY (days(ts_event))
    """)

    spark.sql("""
        CREATE TABLE IF NOT EXISTS lakehouse.silver.quarantaine (
            event_id STRING,
            type STRING,
            source STRING,
            ts_event TIMESTAMP,
            ts_emission STRING,
            region STRING,
            localite_code STRING,
            parcelle_id STRING,
            agriculteur_id STRING,
            culture STRING,
            temperature_c DOUBLE,
            humidite_air_pct DOUBLE,
            humidite_sol_m3m3 DOUBLE,
            precipitation_mm DOUBLE,
            vent_kmh DOUBLE,
            motif_rejet STRING
        ) USING iceberg
    """)

    colonnes = ",\n            ".join(f"{nom} {typ}" for nom, typ in GOLD_TEMPS_REEL_COLUMNS)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS lakehouse.gold.indicateurs_temps_reel (
            {colonnes}
        ) USING iceberg
        PARTITIONED BY (days(window_start))
    """)
    # Évolution de schéma Iceberg : une table créée par une version précédente reçoit les
    # nouvelles colonnes sans réécriture des données (les anciennes colonnes restent, à NULL).
    existantes = {c.name for c in spark.table("lakehouse.gold.indicateurs_temps_reel").schema}
    manquantes = [(n, t) for n, t in GOLD_TEMPS_REEL_COLUMNS if n not in existantes]
    if manquantes:
        ajout = ", ".join(f"{n} {t}" for n, t in manquantes)
        spark.sql(f"ALTER TABLE lakehouse.gold.indicateurs_temps_reel ADD COLUMNS ({ajout})")


def load_historical_baselines(spark: SparkSession) -> DataFrame:
    """Charge les normales historiques depuis silver.mesures_meteo (ou DataFrame vide si absente)."""
    empty_schema = StructType([
        StructField("region", StringType(), True),
        StructField("mois", IntegerType(), True),
        StructField("heure", IntegerType(), True),
        StructField("temp_hist_moyenne_c", DoubleType(), True),
        StructField("humidite_air_hist_moyenne_pct", DoubleType(), True),
    ])
    if spark.catalog.tableExists("lakehouse.silver.mesures_meteo"):
        hist_df = spark.table("lakehouse.silver.mesures_meteo")
        return compute_historical_baselines(hist_df)
    return spark.createDataFrame([], empty_schema)


def write_silver_batch(batch_df: DataFrame, _batch_id: int) -> None:
    """Écrit un micro-batch dans silver.mesures_capteurs et silver.quarantaine."""
    if batch_df.isEmpty():
        return
    valid_df, rejected_df = validate_and_pseudonymize(batch_df, HASH_SALT)
    valid_df.writeTo("lakehouse.silver.mesures_capteurs").append()
    if not rejected_df.isEmpty():
        rejected_df.writeTo("lakehouse.silver.quarantaine").append()


_BASELINES: DataFrame | None = None


def upsert_gold_batch(batch_df: DataFrame, _batch_id: int) -> None:
    """Croise le micro-batch avec les normales ERA5 puis met à jour gold.indicateurs_temps_reel.

    Le croisement est fait ici, sur un DataFrame statique, plutôt que dans le flux : une jointure
    après une agrégation en streaming n'est pas garantie selon le mode de sortie.
    """
    if batch_df.isEmpty():
        return
    spark = batch_df.sparkSession
    enrichi = enrich_with_historical_indicators(batch_df, _BASELINES).select(
        *[nom for nom, _ in GOLD_TEMPS_REEL_COLUMNS]
    )
    enrichi.createOrReplaceTempView("tmp_indicateurs_tr")
    noms = [nom for nom, _ in GOLD_TEMPS_REEL_COLUMNS]
    maj = ", ".join(f"target.{n} = src.{n}" for n in noms)
    cols = ", ".join(noms)
    vals = ", ".join(f"src.{n}" for n in noms)
    spark.sql(f"""
        MERGE INTO lakehouse.gold.indicateurs_temps_reel AS target
        USING tmp_indicateurs_tr AS src
        ON target.window_start = src.window_start
           AND target.window_end = src.window_end
           AND target.region = src.region
        WHEN MATCHED THEN UPDATE SET {maj}
        WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})
    """)
    push_to_mongo(enrichi)


def push_to_mongo(batch_df: DataFrame) -> None:
    """C4 – Envoie les indicateurs du micro-batch dans MongoDB (fraîcheur < 5 min pour le tableau de bord).

    Le volume est faible (régions × fenêtres) : collect() côté driver puis upsert idempotent.
    Une panne de MongoDB ne doit pas arrêter le streaming : l'erreur est journalisée.
    """
    if not os.getenv("MONGO_ROOT_PASSWORD"):
        return
    try:
        from serving.load_mongo import (
            build_realtime_doc,
            build_region_summary_docs,
            get_mongo_client,
            upsert_documents,
        )

        docs = [build_realtime_doc(r.asDict(recursive=True)) for r in batch_df.collect()]
        client = get_mongo_client()
        try:
            db = client[os.getenv("MONGO_DB", "datapulse")]
            upsert_documents(db["indicateurs_temps_reel"], docs)
            upsert_documents(db["resume_regions"], build_region_summary_docs(docs))
        finally:
            client.close()
    except Exception as exc:  # noqa: BLE001 – le streaming continue même si MongoDB est indisponible
        print(f"[streaming] envoi MongoDB impossible : {exc}")


def main() -> None:
    if not HASH_SALT.strip():
        raise SystemExit("HASH_SALT absent : le définir dans .env avant de lancer le streaming.")
    spark = SparkSession.builder.appName("datapulse-streaming-c2").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    ensure_tables(spark)

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Étape 2.3 : archive immuable du flux brut (zone bronze), avant tout nettoyage.
    bronze_query = (
        to_bronze_raw(raw_stream).writeStream.format("iceberg")
        .outputMode("append")
        .option("fanout-enabled", "true")  # écriture partitionnée par jour sans tri préalable
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/bronze_kafka")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .toTable("lakehouse.bronze.kafka_evenements_raw")
    )

    parsed_stream = parse_kafka_events(raw_stream)

    silver_query = (
        parsed_stream.writeStream.foreachBatch(write_silver_batch)
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/silver")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    global _BASELINES
    _BASELINES = load_historical_baselines(spark).cache()
    valid_for_gold, _ = validate_and_pseudonymize(parsed_stream, HASH_SALT)
    indicators_stream = compute_windowed_indicators(valid_for_gold)

    gold_query = (
        indicators_stream.writeStream.outputMode("update")
        .foreachBatch(upsert_gold_batch)
        # Nouveau point de reprise : la fenêtre est passée de 5 min à 1 h glissante (état incompatible).
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/gold_indicateurs_v2")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    # S'arrête (et le conteneur redémarre) dès qu'une des trois requêtes échoue.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
