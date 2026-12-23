"""C4 – Chargement des indicateurs Gold (Iceberg) vers MongoDB (serving).

Lit les tables Iceberg (`gold.indicateurs_temps_reel`, `gold.indicateurs_mensuels_region`,
`gold.indicateurs_hivernage`)
et effectue un upsert idempotent dans MongoDB (`indicateurs_temps_reel`, `resume_regions`,
`indicateurs_batch`).

Usage depuis Spark / Airflow :
  spark-submit /opt/datapulse/serving/load_mongo.py
"""
from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any

from common.settings import adapt_sql, configure_spark, mongo_client, mongo_configured, mongo_db_name, table


# Champs temps réel servis au tableau de bord (indicateurs 1 à 7 de la fiche de cadrage v2).
CHAMPS_TEMPS_REEL = [
    "ts_derniere_prevision",
    "temp_actuelle_c",
    "temp_max_1h_c",
    "pluie_1h_mm",
    "humidite_air_actuelle_pct",
    "humidite_sol_moyenne",
    "nb_alertes_secheresse",
    "nb_evenements",
    "temp_hist_moyenne_c",
    "humidite_air_hist_moyenne_pct",
    "ecart_temp_historique_c",
    "ecart_humidite_air_historique_pct",
    "statut_anomalie_climatique",
]


def build_realtime_doc(row: dict[str, Any], loaded_at: datetime | None = None) -> dict[str, Any]:
    """Construit un document MongoDB pour `indicateurs_temps_reel` avec _id déterministe."""
    ts = row["window_start"]
    ts_iso = ts.isoformat() if hasattr(ts, "isoformat") else str(ts)
    region = row["region"]
    now = loaded_at or datetime.now(timezone.utc)
    doc = {
        "_id": f"{region}_{ts_iso}",
        "region": region,
        "window_start": row["window_start"],
        "window_end": row["window_end"],
    }
    doc.update({champ: row.get(champ) for champ in CHAMPS_TEMPS_REEL})
    doc["computed_at"] = row.get("computed_at") or now
    doc["loaded_at"] = now
    return doc


def build_region_summary_docs(realtime_docs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Retourne le document le plus récent par région pour la collection `resume_regions`."""
    latest_by_region: dict[str, dict[str, Any]] = {}
    for doc in realtime_docs:
        region = doc["region"]
        prev = latest_by_region.get(region)
        if prev is None or str(doc["window_start"]) > str(prev["window_start"]):
            latest_by_region[region] = {**doc, "_id": region}
    return list(latest_by_region.values())


CHAMPS_BATCH = [
    "annee",
    "mois",
    "temp_moyenne_c",
    "temp_max_c",
    "cumul_pluie_mm",
    "nb_jours_sup_40c",
    "cumul_pluie_hivernage_mm",
    "nb_jours_pluie",
]


def build_batch_doc(row: dict[str, Any], granularity: str = "mensuel", loaded_at: datetime | None = None) -> dict[str, Any]:
    """Construit un document MongoDB pour `indicateurs_batch` (indicateurs 8 à 10).

    granularity :
      - "mensuel"   : une ligne par région et par mois (indicateurs 8 et 9) ;
      - "hivernage" : une ligne par région et par année, juin à octobre (indicateur 10).
    """
    region = row["region"]
    date_ref = str(row["date_ref"])
    now = loaded_at or datetime.now(timezone.utc)
    doc = {
        "_id": f"{region}_{granularity}_{date_ref}",
        "region": region,
        "granularity": granularity,
        "date_ref": date_ref,
    }
    doc.update({champ: row.get(champ) for champ in CHAMPS_BATCH if champ in row})
    doc["loaded_at"] = now
    return doc


def get_mongo_client():
    """MONGO_URI sur le serveur UASZ (compte g5), hôte + compte admin en local."""
    return mongo_client()


def upsert_documents(collection, docs: list[dict[str, Any]]) -> int:
    """Upsert idempotent par `_id` dans une collection MongoDB."""
    if not docs:
        return 0
    from pymongo import ReplaceOne

    ops = [ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs]
    result = collection.bulk_write(ops, ordered=False)
    return result.upserted_count + result.modified_count


def ensure_indexes(db) -> None:
    db["indicateurs_temps_reel"].create_index([("region", 1), ("window_start", -1)])
    db["indicateurs_temps_reel"].create_index([("computed_at", -1)])
    db["indicateurs_batch"].create_index([("granularity", 1), ("region", 1), ("date_ref", -1)])


def main() -> None:
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("datapulse-load-mongo-c4").getOrCreate()
    configure_spark(spark)
    if not mongo_configured():
        raise SystemExit(
            "Compte MongoDB absent : définir MONGO_URI (serveur UASZ, Variable Airflow g5_mongo_uri) "
            "ou MONGO_ROOT_PASSWORD (docker-compose local)."
        )
    client = get_mongo_client()
    db = client[mongo_db_name()]
    ensure_indexes(db)

    if spark.catalog.tableExists(table("gold", "indicateurs_temps_reel")):
        rt_rows = [
            r.asDict(recursive=True)
            for r in spark.sql(
                adapt_sql("""
                SELECT * FROM lakehouse.gold.indicateurs_temps_reel
                WHERE window_start >= current_timestamp() - INTERVAL 24 HOURS
                """)
            ).collect()
        ]
        rt_docs = [build_realtime_doc(r) for r in rt_rows]
        upsert_documents(db["indicateurs_temps_reel"], rt_docs)
        upsert_documents(db["resume_regions"], build_region_summary_docs(rt_docs))

    # Indicateurs 8 et 9 : moyennes mensuelles et jours > 40 °C (table gold du job B3).
    if spark.catalog.tableExists(table("gold", "indicateurs_mensuels_region")):
        mensuels = spark.sql(adapt_sql(
            """
            SELECT region, annee, mois,
                   format_string('%04d-%02d', annee, mois) AS date_ref,
                   round(temp_moyenne_c, 2) AS temp_moyenne_c,
                   round(temp_max_c, 2) AS temp_max_c,
                   round(cumul_pluie_mm, 1) AS cumul_pluie_mm,
                   nb_jours_sup_40c
            FROM lakehouse.gold.indicateurs_mensuels_region
            """
        )).collect()
        upsert_documents(
            db["indicateurs_batch"],
            [build_batch_doc(r.asDict(recursive=True), granularity="mensuel") for r in mensuels],
        )

    # Indicateur 10 : cumul de pluie de l'hivernage par année et par région.
    if spark.catalog.tableExists(table("gold", "indicateurs_hivernage")):
        hivernages = spark.sql(adapt_sql(
            """
            SELECT region, annee, CAST(annee AS STRING) AS date_ref,
                   round(cumul_pluie_hivernage_mm, 1) AS cumul_pluie_hivernage_mm,
                   nb_jours_pluie
            FROM lakehouse.gold.indicateurs_hivernage
            """
        )).collect()
        upsert_documents(
            db["indicateurs_batch"],
            [build_batch_doc(r.asDict(recursive=True), granularity="hivernage") for r in hivernages],
        )

    client.close()
    spark.stop()


if __name__ == "__main__":
    main()
