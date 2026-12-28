"""Réglages communs : même code en local (docker-compose) et sur le serveur partagé UASZ (g5)."""
from __future__ import annotations

import re
from pathlib import Path

import pytest

from common import settings

RACINE = Path(__file__).resolve().parents[1]
VARIABLES = [
    "ICEBERG_CATALOG", "ICEBERG_NAMESPACE_PREFIX", "DATALAKE_DIR", "KAFKA_TOPIC", "KAFKA_TOPIC_PREFIX",
    "STREAMING_CHECKPOINT_DIR", "CHECKPOINT_DIR", "MONGO_URI", "MONGO_DB", "MONGO_PASSWORD",
    "MONGO_ROOT_PASSWORD", "GROUPE", "HDFS_USER",
]


@pytest.fixture
def local(monkeypatch):
    for nom in VARIABLES:
        monkeypatch.delenv(nom, raising=False)
    return monkeypatch


@pytest.fixture
def serveur_g5(local):
    """Variables fournies par la plateforme au groupe 5 (conventions, section 4)."""
    local.setenv("GROUPE", "g5")
    local.setenv("ICEBERG_CATALOG", "lake")
    local.setenv("ICEBERG_NAMESPACE_PREFIX", "g5_")
    local.setenv("DATALAKE_DIR", "hdfs://namenode:8020/datalake/g5")
    local.setenv("KAFKA_TOPIC", "g5.events")
    local.setenv("CHECKPOINT_DIR", "hdfs://namenode:8020/datalake/g5/_checkpoints")
    local.setenv("MONGO_URI", "mongodb://g5:secret@mongodb:27017/?authSource=admin")
    local.setenv("MONGO_DB", "g5")
    return local


def test_valeurs_locales_inchangees(local):
    assert settings.table("silver", "mesures_meteo") == "lakehouse.silver.mesures_meteo"
    assert settings.kafka_topic() == "evenements"
    assert settings.datalake_path("bronze", "openmeteo_archive") == "hdfs://namenode:8020/datalake/bronze/openmeteo_archive"
    assert settings.datalake_hdfs_path("bronze") == "/datalake/bronze"
    assert settings.mongo_db_name() == "datapulse"
    assert not settings.mongo_configured()


def test_espace_du_groupe_sur_le_serveur(serveur_g5):
    assert settings.table("gold", "fait_mesure_meteo") == "lake.g5_gold.fait_mesure_meteo"
    assert settings.kafka_topic() == "g5.events"
    assert settings.datalake_path("ref", "localites.csv") == "hdfs://namenode:8020/datalake/g5/ref/localites.csv"
    assert settings.datalake_hdfs_path("bronze") == "/datalake/g5/bronze"
    assert settings.checkpoint_dir() == "hdfs://namenode:8020/datalake/g5/_checkpoints/streaming"
    assert settings.mongo_db_name() == "g5"
    assert settings.mongo_configured()
    assert settings.webhdfs_user() == "g5"


def test_prefixe_kafka_seul(local):
    local.setenv("KAFKA_TOPIC_PREFIX", "g5.")
    assert settings.kafka_topic() == "g5.events"


def test_adapt_sql_reecrit_toutes_les_zones(serveur_g5):
    ddl = (RACINE / "sql" / "01_ddl_iceberg.sql").read_text(encoding="utf-8")
    adapte = settings.adapt_sql(ddl)
    assert "lakehouse.bronze" not in adapte and "lakehouse.gold" not in adapte
    assert "CREATE NAMESPACE IF NOT EXISTS lake.g5_bronze" in adapte
    assert "lake.g5_silver.mesures_meteo" in adapte
    # Rien n'est écrit hors de l'espace du groupe (règle de bon voisinage n° 1).
    for nom in re.findall(r"\blake\.(\w+)\.", adapte):
        assert nom.startswith("g5_"), nom


def test_zone_inconnue_refusee():
    with pytest.raises(ValueError):
        settings.namespace("platinum")


def test_aucun_nom_lakehouse_en_dur_dans_le_code():
    """Toute table passe par common.settings : sinon le code écrirait hors de l'espace g5."""
    fautifs = []
    for dossier in ("spark", "serving", "mapreduce", "ingestion", "api"):
        for fichier in (RACINE / dossier).rglob("*.py"):
            for n, ligne in enumerate(fichier.read_text(encoding="utf-8").splitlines(), 1):
                code = ligne.split("#", 1)[0]
                if re.search(r"[\"'][^\"']*\blakehouse\.(bronze|silver|gold)", code) and "adapt_sql" not in code:
                    fautifs.append(f"{fichier.relative_to(RACINE)}:{n}")
    assert not fautifs, fautifs


def test_aucun_chemin_datalake_en_dur():
    fautifs = []
    for dossier in ("spark", "serving", "mapreduce", "ingestion"):
        for fichier in (RACINE / dossier).rglob("*.py"):
            for n, ligne in enumerate(fichier.read_text(encoding="utf-8").splitlines(), 1):
                if re.search(r"[\"']hdfs:///datalake|[\"']/datalake/", ligne.split("#", 1)[0]):
                    fautifs.append(f"{fichier.relative_to(RACINE)}:{n}")
    assert not fautifs, fautifs


def test_serveur_sans_variables_iceberg(local):
    """Cas réel du streaming g5 : le serveur ne fournit que le topic, Mongo et les checkpoints."""
    local.setenv("KAFKA_TOPIC", "g5.events")
    local.setenv("MONGO_DB", "g5")
    assert settings.groupe() == "g5"
    assert settings.table("silver", "mesures_capteurs") == "lake.g5_silver.mesures_capteurs"
    assert settings.datalake_path("ref") == "hdfs://namenode:8020/datalake/g5/ref"
    assert settings.checkpoint_dir() == "hdfs://namenode:8020/datalake/g5/_checkpoints/streaming"


def test_groupe_reconnu_par_la_base_mongo(local):
    local.setenv("MONGO_DB", "g5")
    assert settings.namespace("gold") == "lake.g5_gold"


def test_fichiers_lances_par_le_serveur():
    assert (RACINE / "spark" / "streaming" / "streaming_job.py").is_file()
    assert (RACINE / "ingestion" / "producer.py").is_file()
    assert (RACINE / "api" / "main.py").is_file()
