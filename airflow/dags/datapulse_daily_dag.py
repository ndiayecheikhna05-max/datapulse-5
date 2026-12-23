"""B6 & B7 – DAG Airflow quotidien : ingestion -> Spark -> contrôles qualité -> NoSQL
+ supervision continue de la fraîcheur du streaming.

DAG du poste local (docker-compose, DATAPULSE_ENV=local). Sur le serveur partagé de l'UASZ,
ce sont les DAG g5_ de g5_datapulse_dags.py qui tournent (préfixe, pool et créneau imposés).
"""
from __future__ import annotations

import logging
import os
import urllib.request
from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
except ImportError:  # Permet l'import du module dans un environnement sans Airflow complet
    DAG = None  # type: ignore
    BashOperator = None  # type: ignore

log = logging.getLogger("datapulse.dag")


def alert_on_failure(context: dict) -> None:
    """Callback d'alerte en cas d'échec d'une tâche Airflow (B6)."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "datapulse_daily_pipeline")
    task_id = getattr(ti, "task_id", "unknown")
    ds = context.get("ds", "N/A")
    msg = f"[ALERTE DataPulse] Échec tâche={task_id} dag={dag_id} date={ds}"
    log.error(msg)

    webhook = os.environ.get("ALERT_WEBHOOK_URL")
    if webhook:
        req = urllib.request.Request(
            webhook,
            data=f'{{"text": "{msg}"}}'.encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            urllib.request.urlopen(req, timeout=5)
        except Exception as exc:  # pragma: no cover
            log.warning("Envoi webhook impossible : %s", exc)


DEFAULT_ARGS = {
    "owner": "datapulse",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": alert_on_failure,
}


def build_dag():
    if DAG is None or BashOperator is None or os.environ.get("DATAPULSE_ENV") != "local":
        return None

    with DAG(
        dag_id="datapulse_daily_pipeline",
        description="Chaîne quotidienne batch DataPulse (ingestion -> Spark -> qualité -> NoSQL) + supervision streaming",
        default_args=DEFAULT_ARGS,
        start_date=datetime(2026, 1, 1),
        schedule="@daily",
        catchup=False,  # Évite ~337 exécutions au démarrage ; backfill manuel : airflow dags backfill -s AAAA-MM-JJ -e AAAA-MM-JJ datapulse_daily_pipeline
        max_active_runs=1,
        tags=["datapulse", "batch", "qualite"],
    ) as dag:
        t_ingest = BashOperator(
            task_id="ingestion_openmeteo_hdfs",
            bash_command=(
                "python -m ingestion.openmeteo_archive --sortie /opt/datapulse/data/bronze "
                "--debut {{ macros.ds_format(ds, '%Y-%m-%d', '%Y') }} "
                "--fin {{ macros.ds_format(ds, '%Y-%m-%d', '%Y') }} && "
                "python -m ingestion.hdfs_bronze --local /opt/datapulse/data/bronze --hdfs /datalake/bronze "
                "--date {{ ds }}"
            ),
        )

        t_bronze_silver = BashOperator(
            task_id="spark_bronze_to_silver",
            bash_command="spark-submit /opt/datapulse/spark/batch/bronze_to_silver.py --date {{ ds }}",
        )

        t_silver_gold = BashOperator(
            task_id="spark_silver_to_gold",
            bash_command="spark-submit /opt/datapulse/spark/batch/silver_to_gold.py",
        )

        # B7 : 3 contrôles qualité (unicité, non-nullité, fraîcheur)
        t_quality_batch = BashOperator(
            task_id="quality_checks_batch",
            bash_command="spark-submit /opt/datapulse/spark/batch/quality_checks.py --mode batch",
        )

        # B7 : supervision que le streaming produit toujours (< 5 min)
        t_streaming_liveness = BashOperator(
            task_id="check_streaming_liveness",
            bash_command="spark-submit /opt/datapulse/spark/batch/quality_checks.py --mode streaming",
        )

        t_load_nosql = BashOperator(
            task_id="load_nosql_serving",
            bash_command="spark-submit /opt/datapulse/serving/load_mongo.py",
        )

        t_ingest >> t_bronze_silver >> t_silver_gold >> t_quality_batch >> t_load_nosql
        t_quality_batch >> t_streaming_liveness

    return dag


dag = build_dag()
