"""C2 – Job Spark Structured Streaming : Kafka -> Iceberg (bronze brut + silver + gold.indicateurs_temps_reel).

Lancement :
  - en local : service `spark-streaming` du docker-compose ;
  - sur le serveur UASZ : service `streaming-g5`, qui exécute spark/streaming/main.py
    (spark-submit --master local[1] --driver-memory 512m, 896 Mo en tout).
Noms du topic, des tables et des points de reprise : common/settings.py (variables d'environnement).
"""
from __future__ import annotations

import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from common.settings import (
    adapt_sql,
    checkpoint_dir,
    configure_spark,
    kafka_bootstrap,
    kafka_topic,
    mongo_client,
    mongo_configured,
    mongo_db_name,
    table,
)
from spark.batch.lakehouse_ddl import ensure_lakehouse_tables
from spark.streaming.transforms import (
    GOLD_TEMPS_REEL_COLUMNS,
    compute_historical_baselines,
    compute_windowed_indicators,
    enrich_with_historical_indicators,
    parse_kafka_events,
    to_bronze_raw,
    to_quarantine_streaming,
    to_silver_capteurs,
    validate_and_pseudonymize,
)

# Sel de pseudonymisation : fourni par l'environnement, jamais écrit dans le code (vérifié au démarrage).
HASH_SALT = os.getenv("HASH_SALT", "")
TRIGGER_INTERVAL = os.getenv("STREAMING_TRIGGER", "30 seconds")
# Les normales ERA5 sont rechargées périodiquement : le batch quotidien peut les créer après
# le démarrage du streaming (plateforme neuve), sans qu'il faille redémarrer le service.
BASELINES_REFRESH_S = int(os.getenv("STREAMING_BASELINES_REFRESH_S", str(6 * 3600)))


def ensure_tables(spark: SparkSession) -> None:
    """Crée les namespaces et tables Iceberg cibles si absents (sql/01, dans l'espace du groupe)."""
    # Bronze Kafka, silver et gold temps réel : un seul schéma, celui de sql/01_ddl_iceberg.sql.
    ensure_lakehouse_tables(spark)

    # Évolution de schéma Iceberg : une table créée par une version précédente reçoit les
    # nouvelles colonnes sans réécriture des données (les anciennes colonnes restent, à NULL).
    existantes = {c.name for c in spark.table(table("gold", "indicateurs_temps_reel")).schema}
    manquantes = [(n, t) for n, t in GOLD_TEMPS_REEL_COLUMNS if n not in existantes]
    if manquantes:
        ajout = ", ".join(f"{n} {t}" for n, t in manquantes)
        spark.sql(f"ALTER TABLE {table('gold', 'indicateurs_temps_reel')} ADD COLUMNS ({ajout})")


def load_historical_baselines(spark: SparkSession) -> DataFrame:
    """Normales historiques par (région, mois, heure).

    Lues de préférence dans gold.normales_1990_2020 (~13 000 lignes, calculées par le batch) :
    le streaming n'a que 896 Mo sur le serveur et ne doit pas relire tout silver (millions de lignes).
    Sinon calculées depuis silver.mesures_meteo, ou DataFrame vide si rien n'existe encore.
    """
    empty_schema = StructType([
        StructField("region", StringType(), True),
        StructField("mois", IntegerType(), True),
        StructField("heure", IntegerType(), True),
        StructField("temp_hist_moyenne_c", DoubleType(), True),
        StructField("humidite_air_hist_moyenne_pct", DoubleType(), True),
    ])
    if spark.catalog.tableExists(table("gold", "normales_1990_2020")):
        normales = spark.table(table("gold", "normales_1990_2020"))
        if not normales.isEmpty():
            return normales.groupBy("region", "mois", "heure").agg(
                F.round(F.avg("temp_normale_c"), 2).alias("temp_hist_moyenne_c"),
                F.round(F.avg("humidite_normale_pct"), 1).alias("humidite_air_hist_moyenne_pct"),
            )
    if spark.catalog.tableExists(table("silver", "mesures_meteo")):
        hist_df = spark.table(table("silver", "mesures_meteo"))
        return compute_historical_baselines(hist_df)
    return spark.createDataFrame([], empty_schema)


_BASELINES: DataFrame | None = None
_BASELINES_AT = 0.0


def current_baselines(spark: SparkSession) -> DataFrame:
    """Normales en cache, rechargées toutes les BASELINES_REFRESH_S secondes."""
    global _BASELINES, _BASELINES_AT
    if _BASELINES is None or time.monotonic() - _BASELINES_AT > BASELINES_REFRESH_S:
        if _BASELINES is not None:
            _BASELINES.unpersist()
        _BASELINES = load_historical_baselines(spark).cache()
        _BASELINES_AT = time.monotonic()
    return _BASELINES


def write_silver_batch(batch_df: DataFrame, _batch_id: int) -> None:
    """Écrit un micro-batch dans silver.mesures_capteurs et silver.quarantaine."""
    if batch_df.isEmpty():
        return
    valid_df, rejected_df = validate_and_pseudonymize(batch_df, HASH_SALT)
    to_silver_capteurs(valid_df).writeTo(table("silver", "mesures_capteurs")).append()
    if not rejected_df.isEmpty():
        to_quarantine_streaming(rejected_df).writeTo(table("silver", "quarantaine")).append()


def upsert_gold_batch(batch_df: DataFrame, _batch_id: int) -> None:
    """Croise le micro-batch avec les normales ERA5 puis met à jour gold.indicateurs_temps_reel.

    Le croisement est fait ici, sur un DataFrame statique, plutôt que dans le flux : une jointure
    après une agrégation en streaming n'est pas garantie selon le mode de sortie.
    """
    if batch_df.isEmpty():
        return
    spark = batch_df.sparkSession
    enrichi = enrich_with_historical_indicators(batch_df, current_baselines(spark)).select(
        *[nom for nom, _ in GOLD_TEMPS_REEL_COLUMNS]
    )
    enrichi.createOrReplaceTempView("tmp_indicateurs_tr")
    noms = [nom for nom, _ in GOLD_TEMPS_REEL_COLUMNS]
    maj = ", ".join(f"target.{n} = src.{n}" for n in noms)
    cols = ", ".join(noms)
    vals = ", ".join(f"src.{n}" for n in noms)
    spark.sql(adapt_sql(f"""
        MERGE INTO lakehouse.gold.indicateurs_temps_reel AS target
        USING tmp_indicateurs_tr AS src
        ON target.window_start = src.window_start
           AND target.window_end = src.window_end
           AND target.region = src.region
        WHEN MATCHED THEN UPDATE SET {maj}
        WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})
    """))
    push_to_mongo(enrichi)


def push_to_mongo(batch_df: DataFrame) -> None:
    """C4 – Envoie les indicateurs du micro-batch dans MongoDB (fraîcheur < 5 min pour le tableau de bord).

    Le volume est faible (régions × fenêtres) : collect() côté driver puis upsert idempotent.
    Une panne de MongoDB ne doit pas arrêter le streaming : l'erreur est journalisée.
    """
    if not mongo_configured():
        return
    try:
        from serving.load_mongo import (
            build_realtime_doc,
            build_region_summary_docs,
            upsert_documents,
        )

        docs = [build_realtime_doc(r.asDict(recursive=True)) for r in batch_df.collect()]
        client = mongo_client()
        try:
            db = client[mongo_db_name()]
            upsert_documents(db["indicateurs_temps_reel"], docs)
            upsert_documents(db["resume_regions"], build_region_summary_docs(docs))
        finally:
            client.close()
    except Exception as exc:  # noqa: BLE001 – le streaming continue même si MongoDB est indisponible
        print(f"[streaming] envoi MongoDB impossible : {exc}")


def main() -> None:
    if not HASH_SALT.strip():
        raise SystemExit("HASH_SALT absent : le définir dans .env avant de lancer le streaming.")
    groupe = os.getenv("GROUPE", "datapulse")
    spark = SparkSession.builder.appName(f"{groupe}-streaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    configure_spark(spark)
    checkpoints = checkpoint_dir()
    ensure_tables(spark)

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap())
        .option("subscribe", kafka_topic())
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Étape 2.3 : archive immuable du flux brut (zone bronze), avant tout nettoyage.
    bronze_query = (
        to_bronze_raw(raw_stream).writeStream.format("iceberg")
        .outputMode("append")
        .option("fanout-enabled", "true")  # écriture partitionnée par jour sans tri préalable
        .option("checkpointLocation", f"{checkpoints}/bronze_kafka")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .toTable(table("bronze", "kafka_evenements_raw"))
    )

    parsed_stream = parse_kafka_events(raw_stream)

    silver_query = (
        parsed_stream.writeStream.foreachBatch(write_silver_batch)
        .option("checkpointLocation", f"{checkpoints}/silver")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    current_baselines(spark)  # premier chargement des normales avant le premier micro-batch
    valid_for_gold, _ = validate_and_pseudonymize(parsed_stream, HASH_SALT)
    indicators_stream = compute_windowed_indicators(valid_for_gold)

    gold_query = (
        indicators_stream.writeStream.outputMode("update")
        .foreachBatch(upsert_gold_batch)
        # Nouveau point de reprise : la fenêtre est passée de 5 min à 1 h glissante (état incompatible).
        .option("checkpointLocation", f"{checkpoints}/gold_indicateurs_v2")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    # S'arrête (et le conteneur redémarre) dès qu'une des trois requêtes échoue.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
