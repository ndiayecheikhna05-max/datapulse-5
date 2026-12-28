"""Réglages communs lus dans l'environnement : un même code pour le poste local et le serveur UASZ.

En local (docker-compose), aucune variable n'est nécessaire : les valeurs par défaut reprennent
les noms historiques du projet (catalogue `lakehouse`, topic `evenements`, `/datalake`).
Sur la plateforme partagée de l'UASZ, la plateforme fournit les variables du groupe
(conventions DataPulse, section 4) et le code écrit uniquement dans l'espace du groupe :

    ICEBERG_CATALOG=lake  ICEBERG_NAMESPACE_PREFIX=g5_   -> tables lake.g5_bronze.…
    KAFKA_TOPIC=g5.events                                -> topic du groupe
    DATALAKE_DIR=hdfs://namenode:8020/datalake/g5        -> fichiers HDFS du groupe
    MONGO_URI / MONGO_DB=g5                              -> base MongoDB du groupe
"""
from __future__ import annotations

import os
import re
from pathlib import Path
from urllib.parse import urlparse

ZONES = ("bronze", "silver", "gold")
REPO_ROOT = Path(__file__).resolve().parents[1]


def _env(nom: str, defaut: str = "") -> str:
    valeur = os.environ.get(nom)
    return valeur if valeur not in (None, "") else defaut


_GROUPE = re.compile(r"^(g\d+)$")
_TOPIC_GROUPE = re.compile(r"^(g\d+)\.")


def groupe() -> str:
    """Groupe de la plateforme partagée (g5), ou "" en local.

    Le serveur ne fournit pas toujours GROUPE ni les variables Iceberg au streaming : on reconnaît
    alors le groupe à son topic (g5.events) ou à sa base MongoDB (g5), qu'il fournit toujours.
    """
    explicite = _env("GROUPE")
    if _GROUPE.match(explicite):
        return explicite
    topic = _TOPIC_GROUPE.match(_env("KAFKA_TOPIC") or _env("KAFKA_TOPIC_PREFIX"))
    if topic:
        return topic.group(1)
    base = _GROUPE.match(_env("MONGO_DB"))
    return base.group(1) if base else ""


# ------------------------------------------------------------------ Iceberg
def catalog() -> str:
    """`lakehouse` en local ; `lake` sur le serveur (catalogue déjà configuré, jamais redéfini ici)."""
    return _env("ICEBERG_CATALOG", "lake" if groupe() else "lakehouse")


def namespace_prefix() -> str:
    if "ICEBERG_NAMESPACE_PREFIX" in os.environ:
        return os.environ["ICEBERG_NAMESPACE_PREFIX"]
    g = groupe()
    return f"{g}_" if g else ""


def namespace(zone: str) -> str:
    """Espace Iceberg d'une zone : `lakehouse.bronze` en local, `lake.g5_bronze` sur le serveur."""
    if zone not in ZONES:
        raise ValueError(f"zone inconnue : {zone}")
    return f"{catalog()}.{namespace_prefix()}{zone}"


def table(zone: str, nom: str) -> str:
    return f"{namespace(zone)}.{nom}"


_NOM_HISTORIQUE = re.compile(r"\blakehouse\.(bronze|silver|gold)\b")


def adapt_sql(texte: str) -> str:
    """Réécrit les noms `lakehouse.<zone>` des scripts sql/ vers l'espace du groupe."""
    return _NOM_HISTORIQUE.sub(lambda m: namespace(m.group(1)), texte)


# ------------------------------------------------------------------ HDFS
def datalake_dir() -> str:
    """Racine HDFS du groupe, sous forme d'URL (hdfs://namenode:8020/datalake[/g5])."""
    g = groupe()
    defaut = f"hdfs://namenode:8020/datalake/{g}" if g else "hdfs://namenode:8020/datalake"
    return _env("DATALAKE_DIR", defaut).rstrip("/")


def datalake_path(*parties: str) -> str:
    """URL HDFS sous la racine du groupe, pour Spark : datalake_path("bronze", "openmeteo_archive")."""
    return "/".join([datalake_dir(), *[p.strip("/") for p in parties]])


def datalake_hdfs_path(*parties: str) -> str:
    """Même chemin sans schéma ni hôte, pour WebHDFS : /datalake/g5/bronze/…"""
    return urlparse(datalake_path(*parties)).path


def checkpoint_dir() -> str:
    """Points de reprise du streaming (/datalake/gN/_checkpoints/streaming sur le serveur)."""
    explicite = _env("STREAMING_CHECKPOINT_DIR")
    if explicite:
        return explicite.rstrip("/")
    base = _env("CHECKPOINT_DIR")
    if base:
        return base.rstrip("/") + "/streaming"
    g = groupe()
    if g:
        return f"hdfs://namenode:8020/datalake/{g}/_checkpoints/streaming"
    return "hdfs://namenode:8020/checkpoints/streaming"


def webhdfs_user() -> str:
    return _env("HDFS_USER", groupe() or "datapulse")


# ------------------------------------------------------------------ Kafka
def kafka_bootstrap() -> str:
    return _env("KAFKA_BOOTSTRAP", "kafka:9092")


def kafka_topic() -> str:
    explicite = _env("KAFKA_TOPIC")
    if explicite:
        return explicite
    prefixe = _env("KAFKA_TOPIC_PREFIX")
    return f"{prefixe}events" if prefixe else "evenements"


# ------------------------------------------------------------------ MongoDB
def mongo_db_name() -> str:
    return _env("MONGO_DB", "datapulse")


def mongo_configured() -> bool:
    return bool(_env("MONGO_URI") or _env("MONGO_PASSWORD") or _env("MONGO_ROOT_PASSWORD"))


def mongo_client():
    """Client MongoDB : MONGO_URI (serveur UASZ) sinon hôte + compte (docker-compose local)."""
    from pymongo import MongoClient

    uri = _env("MONGO_URI")
    if uri:
        return MongoClient(uri)
    password = _env("MONGO_PASSWORD") or os.environ["MONGO_ROOT_PASSWORD"]
    return MongoClient(
        host=_env("MONGO_HOST", "mongodb"),
        port=int(_env("MONGO_PORT", "27017")),
        username=_env("MONGO_USER") or _env("MONGO_ROOT_USER", "admin"),
        password=password,
        authSource="admin",
    )


# ------------------------------------------------------------------ Spark
def configure_spark(spark) -> None:
    """Réglages communs à tous les jobs, compatibles Spark 3.5 (local) et 4.1 (serveur).

    Spark 4 active le mode ANSI par défaut : un cast invalide lèverait une erreur au lieu de
    donner NULL, alors que le nettoyage silver compte sur NULL pour envoyer la ligne en quarantaine.
    """
    spark.conf.set("spark.sql.ansi.enabled", "false")
    if spark.sparkContext.master.startswith("local"):
        spark.conf.set("spark.sql.shuffle.partitions", _env("SPARK_SHUFFLE_PARTITIONS", "4"))
