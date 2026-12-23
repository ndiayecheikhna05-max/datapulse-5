"""DAG du groupe g5 pour la plateforme partagée de l'UASZ (Airflow 3, conventions DataPulse).

Trois DAG, tous préfixés `g5_` et marqués du tag `g5` :
  - g5_batch_quotidien       : chaque jour à 05:00 UTC (créneau du groupe 5) :
                               ingestion -> bronze -> silver -> gold -> qualité -> MongoDB
                               + supervision du streaming ;
  - g5_chargement_historique : lancé à la main, télécharge l'historique ERA5 depuis 1990
                               par paquets (350 fichiers par run) puis le traite ;
  - g5_mapreduce_comparatif  : lancé à la main, même indicateur en Hadoop Streaming et en Spark,
                               durées affichées dans les journaux (étape 4.4).

Les jobs Spark et MapReduce passent tous par le pool `spark` (2 jobs au plus pour les 6 groupes),
avec 1 exécuteur de 1 Go et un driver de 512 Mo.

Airflow est partagé : ses tâches ne reçoivent pas les variables du groupe. Le DAG les passe
donc lui-même (env_vars / env). Les secrets (compte MongoDB g5, sel de pseudonymisation) ne
sont jamais écrits ici : ils sont lus dans les Variables Airflow `g5_mongo_uri` et
`g5_hash_salt`, à renseigner selon la méthode indiquée par l'enseignante.

Ce fichier n'est actif que sur le serveur : en local (DATAPULSE_ENV=local), c'est
datapulse_daily_dag.py qui tourne.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

log = logging.getLogger("g5.dag")

GROUPE = "g5"


def trouver_depot() -> str:
    """Copie du dépôt vue par Airflow.

    Les conventions citent deux emplacements (/opt/... dans l'exemple de DAG, /srv/... pour le
    clone) : on prend le premier qui contient vraiment nos jobs, puis le dossier de ce fichier
    s'il est lu directement depuis le dépôt. G5_REPO permet de forcer un chemin.
    """
    candidats = [
        os.environ.get("G5_REPO", ""),
        f"/opt/datapulse/groupes/{GROUPE}",
        f"/srv/datapulse/groupes/{GROUPE}",
        str(Path(__file__).resolve().parents[2]),
    ]
    for chemin in candidats:
        if chemin and (Path(chemin) / "spark" / "batch" / "bronze_to_silver.py").is_file():
            return chemin
    return f"/opt/datapulse/groupes/{GROUPE}"


REPO = trouver_depot()
DATALAKE_HDFS = f"/datalake/{GROUPE}"
STAGING = f"/tmp/datapulse_{GROUPE}/bronze"   # fichiers bruts avant dépôt dans HDFS

# Réglages du groupe (section 4 des conventions), passés à chaque tâche.
GROUPE_ENV = {
    "GROUPE": GROUPE,
    "PYTHONPATH": REPO,
    "ICEBERG_CATALOG": "lake",
    "ICEBERG_NAMESPACE_PREFIX": f"{GROUPE}_",
    "DATALAKE_DIR": f"hdfs://namenode:8020{DATALAKE_HDFS}",
    "KAFKA_BOOTSTRAP": "kafka:9092",
    "KAFKA_TOPIC": f"{GROUPE}.events",
    "MONGO_HOST": "mongodb",
    "MONGO_PORT": "27017",
    "MONGO_DB": GROUPE,
    "WEBHDFS_URL": "http://namenode:9870",
    "HDFS_USER": GROUPE,
    "STAGING_DIR": STAGING,
    "DATAPULSE_DDL": f"{REPO}/sql/01_ddl_iceberg.sql",
    # Secrets : Variables Airflow (templates Jinja résolus à l'exécution, jamais dans le dépôt)
    "MONGO_URI": "{{ var.value.get('g5_mongo_uri', '') }}",
    "HASH_SALT": "{{ var.value.get('g5_hash_salt', '') }}",
}

# Mémoire attribuée à chaque job batch (section 7 des conventions).
SPARK_RESSOURCES = {
    "executor_memory": "1g",
    "executor_cores": 1,
    "total_executor_cores": 1,
    "driver_memory": "512m",
}

try:  # Airflow 3 (serveur UASZ)
    from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.sdk import DAG
except ImportError:  # poste local (Airflow 2) ou tests : le module reste importable
    DAG = None  # type: ignore
    BashOperator = None  # type: ignore
    SparkSubmitOperator = None  # type: ignore


def alerte_echec(context: dict) -> None:
    """Alerte en cas d'échec : visible dans les journaux du DAG (et webhook si configuré)."""
    ti = context.get("task_instance")
    log.error(
        "[ALERTE %s] Échec tâche=%s dag=%s date=%s",
        GROUPE, getattr(ti, "task_id", "?"), getattr(ti, "dag_id", "?"), context.get("ds", "?"),
    )


DEFAULT_ARGS = {
    "owner": GROUPE,
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": alerte_echec,
}


def spark_job(task_id: str, script: str, *args: str):
    """Job PySpark du dépôt, soumis au cluster partagé dans le pool `spark`."""
    return SparkSubmitOperator(
        task_id=task_id,
        application=f"{REPO}/{script}",
        application_args=list(args),
        name=f"{GROUPE}-{task_id}",
        env_vars=GROUPE_ENV,
        pool="spark",
        **SPARK_RESSOURCES,
    )


def bash(task_id: str, commande: str, pool: str | None = None, **kwargs):
    extra = {"pool": pool} if pool else {}
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {REPO} && {commande}",
        env=GROUPE_ENV,
        append_env=True,
        **extra,
        **kwargs,
    )


def ingestion(task_id: str, debut: str, fin: str, max_requetes: int = 350):
    """Téléchargement Open-Meteo (archive ERA5) puis dépôt idempotent dans HDFS bronze."""
    return bash(
        task_id,
        f"python -m ingestion.openmeteo_archive --sortie {STAGING} --debut {debut} --fin {fin} "
        f"--max-requetes {max_requetes} && "
        f"python -m ingestion.hdfs_bronze --local {STAGING} --date {{{{ ds }}}} --referentiel",
        execution_timeout=timedelta(hours=3),
    )


def build_dags() -> list:
    if DAG is None or os.environ.get("DATAPULSE_ENV") == "local":
        return []

    dags = []

    with DAG(
        dag_id=f"{GROUPE}_batch_quotidien",
        description="g5 – T2 Climat : ingestion ERA5 -> bronze -> silver -> gold -> qualité -> MongoDB",
        default_args=DEFAULT_ARGS,
        start_date=datetime(2026, 12, 1),
        schedule="0 5 * * *",            # créneau du groupe 5 (UTC)
        catchup=False,
        max_active_runs=1,
        tags=[GROUPE],
    ) as quotidien:
        annee = "{{ macros.ds_format(ds, '%Y-%m-%d', '%Y') }}"
        t_ingest = ingestion("ingestion_openmeteo_hdfs", annee, annee)
        t_silver = spark_job("spark_bronze_to_silver", "spark/batch/bronze_to_silver.py", "--date", "{{ ds }}")
        t_gold = spark_job("spark_silver_to_gold", "spark/batch/silver_to_gold.py")
        t_qualite = spark_job("quality_checks_batch", "spark/batch/quality_checks.py", "--mode", "batch")
        t_stream = spark_job("check_streaming_liveness", "spark/batch/quality_checks.py", "--mode", "streaming")
        t_mongo = spark_job("load_nosql_serving", "serving/load_mongo.py")

        t_ingest >> t_silver >> t_gold >> t_qualite >> t_mongo
        t_qualite >> t_stream
    dags.append(quotidien)

    with DAG(
        dag_id=f"{GROUPE}_chargement_historique",
        description="g5 – chargement de l'historique ERA5 depuis 1990 (à relancer jusqu'à complétude)",
        default_args={**DEFAULT_ARGS, "retries": 0},
        start_date=datetime(2026, 12, 1),
        schedule=None,                   # déclenché à la main, pendant le créneau du groupe
        catchup=False,
        max_active_runs=1,
        tags=[GROUPE],
    ) as historique:
        # Les années déjà complètes sont sautées : chaque run avance de 350 fichiers (~2 h).
        t_ingest = ingestion("ingestion_historique", "1990", "{{ macros.ds_format(ds, '%Y-%m-%d', '%Y') }}")
        t_silver = spark_job("spark_bronze_to_silver", "spark/batch/bronze_to_silver.py", "--date", "{{ ds }}")
        t_gold = spark_job("spark_silver_to_gold", "spark/batch/silver_to_gold.py")
        t_ingest >> t_silver >> t_gold
    dags.append(historique)

    with DAG(
        dag_id=f"{GROUPE}_mapreduce_comparatif",
        description="g5 – étape 4.4 : pluie moyenne par région et par mois, MapReduce puis Spark",
        default_args={**DEFAULT_ARGS, "retries": 0},
        start_date=datetime(2026, 12, 1),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        tags=[GROUPE],
    ) as comparatif:
        entree = f"{DATALAKE_HDFS}/silver/mesures_meteo_csv"
        sortie = f"{DATALAKE_HDFS}/mapreduce/sortie"
        t_export = spark_job("export_silver_csv", "mapreduce/export_silver_csv.py")
        t_mr = bash(
            "indicateur_mapreduce",
            "export HADOOP_HEAPSIZE_MAX=512m && "
            f"(hdfs dfs -rm -r -f {sortie} || true) && debut=$(date +%s) && "
            "hadoop jar $HADOOP_STREAMING_JAR -D mapreduce.framework.name=local "
            f"-files {REPO}/mapreduce/mapper.py,{REPO}/mapreduce/reducer.py "
            "-mapper 'python3 mapper.py' -reducer 'python3 reducer.py' "
            f"-input {entree} -output {sortie} && "
            'echo "[B5] MapReduce : $(( $(date +%s) - debut )) s"',
            pool="spark",
        )
        t_spark = spark_job("indicateur_spark", "mapreduce/spark_pluie_moyenne.py")
        t_export >> t_mr >> t_spark
    dags.append(comparatif)

    return dags


for _dag in build_dags():
    globals()[_dag.dag_id] = _dag
