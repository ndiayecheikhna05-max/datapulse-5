"""DAG du groupe 5 pour le serveur UASZ : nommage, pool, créneau et absence de secret."""
from __future__ import annotations

from pathlib import Path

import airflow.dags.g5_datapulse_dags as g5

SOURCE = Path(g5.__file__).read_text(encoding="utf-8")


def test_variables_du_groupe_passees_aux_taches():
    env = g5.GROUPE_ENV
    assert env["ICEBERG_CATALOG"] == "lake"
    assert env["ICEBERG_NAMESPACE_PREFIX"] == "g5_"
    assert env["KAFKA_TOPIC"] == "g5.events"
    assert env["DATALAKE_DIR"].endswith("/datalake/g5")
    assert env["MONGO_DB"] == "g5"
    assert env["PYTHONPATH"] == g5.REPO


def test_secrets_lus_dans_les_variables_airflow():
    assert "var.value" in g5.GROUPE_ENV["MONGO_URI"]
    assert "var.value" in g5.GROUPE_ENV["HASH_SALT"]
    assert "mongodb://" not in SOURCE


def test_conventions_de_la_plateforme():
    assert 'schedule="0 5 * * *"' in SOURCE        # créneau du groupe 5
    assert 'pool="spark"' in SOURCE                # pool obligatoire
    assert "tags=[GROUPE]" in SOURCE
    assert SOURCE.count('dag_id=f"{GROUPE}_') == 3
    assert g5.SPARK_RESSOURCES["executor_memory"] == "1g"
    assert g5.SPARK_RESSOURCES["driver_memory"] == "512m"


def test_inactif_sans_airflow_3(monkeypatch):
    monkeypatch.setenv("DATAPULSE_ENV", "local")
    assert g5.build_dags() == []


def test_depot_trouve_meme_hors_du_serveur():
    # Dans les tests, le dépôt est celui du poste : trouvé via le dossier du fichier DAG.
    assert (Path(g5.REPO) / "spark" / "batch" / "bronze_to_silver.py").is_file()
