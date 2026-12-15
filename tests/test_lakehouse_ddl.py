"""Le DDL du lakehouse se découpe en instructions exécutables une par une (sans PySpark)."""
from pathlib import Path

from spark.batch.lakehouse_ddl import ensure_lakehouse_tables, sql_statements

DDL = Path(__file__).resolve().parents[1] / "sql" / "01_ddl_iceberg.sql"


def test_commentaires_et_points_virgules():
    texte = "-- titre ; avec point-virgule\nCREATE A;\n\n  -- note\nCREATE B (x INT);\n"
    assert sql_statements(texte) == ["CREATE A", "CREATE B (x INT)"]


def test_ddl_du_depot_cree_toutes_les_tables_lues_par_les_jobs():
    instructions = sql_statements(DDL.read_text(encoding="utf-8"))
    assert all(i.upper().startswith(("CREATE", "ALTER TABLE")) for i in instructions)
    # Les tables batch très partitionnées ont un ordre d'écriture (pas de FanoutWriter -> OOM)
    ordonnees = [i.split()[2] for i in instructions if "WRITE DISTRIBUTED BY PARTITION" in i]
    assert {"lakehouse.silver.mesures_meteo", "lakehouse.bronze.openmeteo_archive_raw",
            "lakehouse.gold.fait_mesure_meteo"} <= set(ordonnees)
    texte = "\n".join(instructions)
    for table in ("bronze.openmeteo_archive_raw", "bronze.kafka_evenements_raw",
                  "silver.mesures_meteo", "silver.quarantaine", "gold.fait_mesure_meteo",
                  "gold.indicateurs_temps_reel"):
        assert f"lakehouse.{table}" in texte


def test_ensure_execute_chaque_instruction():
    class FauxSpark:
        def __init__(self):
            self.executees = []

        def sql(self, requete):
            self.executees.append(requete)

    spark = FauxSpark()
    n = ensure_lakehouse_tables(spark, str(DDL))
    assert n == len(spark.executees) > 0
    assert spark.executees[0].startswith("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
