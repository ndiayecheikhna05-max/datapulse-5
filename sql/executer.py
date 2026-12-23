"""Exécute un script de sql/ dans l'espace du groupe et affiche chaque résultat.

Les scripts sont écrits avec le catalogue local (`lakehouse.gold.…`) ; ce lanceur les réécrit
vers l'espace du groupe (`lake.g5_gold.…` sur le serveur UASZ) avec common.settings.adapt_sql.

Sur le serveur, depuis un terminal ou un notebook JupyterHub (Spark local, 384 Mo) :
    GROUPE=g5 ICEBERG_CATALOG=lake ICEBERG_NAMESPACE_PREFIX=g5_ \\
        python3 -m sql.executer sql/03_iceberg_time_travel.sql
En local :
    docker compose exec spark-master spark-submit /opt/datapulse/sql/executer.py /opt/datapulse/sql/02_analytics_gold.sql
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

RACINE = str(Path(__file__).resolve().parents[1])
if RACINE not in sys.path:
    sys.path.insert(0, RACINE)

from common.settings import adapt_sql, configure_spark  # noqa: E402
from spark.batch.lakehouse_ddl import sql_statements  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("script", type=Path, help="fichier .sql à exécuter")
    p.add_argument("--lignes", type=int, default=30, help="lignes affichées par résultat")
    p.add_argument("--local", action="store_true", help="Spark local[1] avec 384 Mo (JupyterHub)")
    args = p.parse_args(argv)

    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName("datapulse-sql")
    if args.local:
        builder = builder.master("local[1]").config("spark.driver.memory", "384m")
    spark = builder.getOrCreate()
    configure_spark(spark)
    try:
        for i, instruction in enumerate(sql_statements(adapt_sql(args.script.read_text(encoding="utf-8"))), 1):
            print(f"\n-- [{i}] {' '.join(instruction.split())[:160]}")
            spark.sql(instruction).show(args.lignes, truncate=False)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
