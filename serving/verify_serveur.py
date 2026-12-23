"""verify.sh, version serveur UASZ : état de la plateforme du groupe sans accès à Docker.

Lancé par verify.sh quand la commande docker est absente (terminal JupyterLab de la
plateforme partagée). Les services sont joints par leur nom (namenode, kafka, mongodb,
spark-master…), comme l'indiquent les conventions DataPulse (section 6).

Variables lues (aucune n'est écrite dans le dépôt) :
  GROUPE (g5), KAFKA_TOPIC, ICEBERG_CATALOG, ICEBERG_NAMESPACE_PREFIX, DATALAKE_DIR : valeurs
      du groupe, déduites de GROUPE si absentes ;
  MONGO_URI         : compte g5 de MongoDB (à exporter dans le terminal, jamais enregistré) ;
  AIRFLOW_URL, AIRFLOW_USER, AIRFLOW_PASSWORD : API d'Airflow (compte du groupe) ;
  API_URL           : API du groupe (bonus).

Usage :
    ./verify.sh                                # choisit ce script automatiquement sans docker
    python3 -m serving.verify_serveur --fraicheur   # âge en secondes du dernier indicateur
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime, timezone

GROUPE = os.environ.setdefault("GROUPE", "g5")
os.environ.setdefault("ICEBERG_CATALOG", "lake")
os.environ.setdefault("ICEBERG_NAMESPACE_PREFIX", f"{GROUPE}_")
os.environ.setdefault("KAFKA_TOPIC", f"{GROUPE}.events")
os.environ.setdefault("DATALAKE_DIR", f"hdfs://namenode:8020/datalake/{GROUPE}")
os.environ.setdefault("MONGO_DB", GROUPE)

from common.settings import (  # noqa: E402  (variables du groupe fixées juste au-dessus)
    datalake_hdfs_path,
    kafka_bootstrap,
    kafka_topic,
    mongo_client,
    mongo_configured,
    mongo_db_name,
    namespace,
    table,
)

PLATEFORME = os.environ.get("PLATEFORME_URL", "https://10.158.31.80")
ECHECS = 0


def ok(msg: str) -> None:
    print(f"  \033[32m[OK]\033[0m {msg}")


def ko(msg: str) -> None:
    global ECHECS
    ECHECS += 1
    print(f"  \033[31m[KO]\033[0m {msg}")


def info(msg: str) -> None:
    print(f"       {msg}")


def http_get(url: str, **kwargs):
    import requests

    # Certificat racine de la plateforme pas forcément installé dans le terminal : pas de vérification.
    return requests.get(url, timeout=10, verify=False, **kwargs)


# ---------------------------------------------------------------- 1. services
def verifier_services() -> None:
    print("1. Services joignables")
    import urllib3

    urllib3.disable_warnings()
    cibles = {
        "HDFS (namenode)": f"http://namenode:9870/webhdfs/v1{datalake_hdfs_path()}?op=GETFILESTATUS&user.name={GROUPE}",
        "Spark (spark-master)": "http://spark-master:8080/json/",
    }
    for nom, url in cibles.items():
        try:
            r = http_get(url)
            ok(f"{nom} : HTTP {r.status_code}") if r.status_code < 400 else ko(f"{nom} : HTTP {r.status_code}")
        except Exception as exc:  # noqa: BLE001
            ko(f"{nom} : {exc.__class__.__name__}")
    try:
        from confluent_kafka.admin import AdminClient

        topics = AdminClient({"bootstrap.servers": kafka_bootstrap()}).list_topics(timeout=10).topics
        t = topics.get(kafka_topic())
        if t is None:
            ko(f"Kafka : topic {kafka_topic()} absent")
        else:
            ok(f"Kafka : topic {kafka_topic()}, {len(t.partitions)} partition(s)")
    except Exception as exc:  # noqa: BLE001
        ko(f"Kafka : {exc}")
    if mongo_configured():
        try:
            client = mongo_client()
            client[mongo_db_name()].command("ping")
            ok(f"MongoDB : base {mongo_db_name()}")
            client.close()
        except Exception as exc:  # noqa: BLE001
            ko(f"MongoDB : {exc.__class__.__name__}")
    else:
        ko("MongoDB : exporter MONGO_URI (compte g5) dans le terminal")
    api = os.environ.get("API_URL", f"{PLATEFORME}/{GROUPE}/api/health")
    try:
        r = http_get(api)
        ok(f"API : {r.status_code} {r.text[:80]}") if r.status_code == 200 else ko(f"API : HTTP {r.status_code}")
    except Exception as exc:  # noqa: BLE001
        ko(f"API : {exc.__class__.__name__}")


# ---------------------------------------------------------------- 2. mémoire
def verifier_memoire() -> None:
    print("2. Mémoire (limites de la plateforme partagée)")
    info(f"producer-{GROUPE} ≤ 192 Mo, streaming-{GROUPE} ≤ 896 Mo, batch : 1 exécuteur de 1 Go + driver 512 Mo")
    info("docker stats n'est pas accessible depuis JupyterLab : mesure fournie par l'enseignante")


# ---------------------------------------------------------------- 3. Kafka
def verifier_kafka() -> None:
    print(f"3. Flux Kafka (topic {kafka_topic()})")
    try:
        from confluent_kafka import Consumer, TopicPartition

        consommateur = Consumer({
            "bootstrap.servers": kafka_bootstrap(),
            "group.id": f"{GROUPE}-verify",
            "enable.auto.commit": False,
        })
        partitions = consommateur.list_topics(kafka_topic(), timeout=10).topics[kafka_topic()].partitions

        def total() -> int:
            return sum(consommateur.get_watermark_offsets(TopicPartition(kafka_topic(), p), timeout=10)[1]
                       for p in partitions)

        o1 = total()
        time.sleep(5)
        o2 = total()
        debit = (o2 - o1) / 5
        # Dernier message : on se place juste avant la fin de la partition 0.
        bas, haut = consommateur.get_watermark_offsets(TopicPartition(kafka_topic(), 0), timeout=10)
        dernier = None
        if haut > bas:
            consommateur.assign([TopicPartition(kafka_topic(), 0, haut - 1)])
            msg = consommateur.poll(10)
            if msg is not None and msg.error() is None:
                dernier = msg.value().decode("utf-8", "replace")[:300]
        consommateur.close()
        ok(f"dernier message : {dernier}") if dernier else ko("aucun message lu")
        if debit >= 10:
            ok(f"débit : {debit:.0f} événements/s sur {len(partitions)} partition(s)")
        else:
            ko(f"débit : {debit:.1f} événements/s (< 10)")
    except Exception as exc:  # noqa: BLE001
        ko(f"Kafka : {exc}")


# ---------------------------------------------------------------- 4. lakehouse
TABLES = [
    ("bronze", "openmeteo_archive_raw"),
    ("bronze", "kafka_evenements_raw"),
    ("silver", "mesures_meteo"),
    ("silver", "mesures_capteurs"),
    ("silver", "quarantaine"),
    ("gold", "fait_mesure_meteo"),
    ("gold", "indicateurs_temps_reel"),
]


def verifier_lakehouse() -> None:
    print(f"4. Lignes par zone ({namespace('bronze')}, {namespace('silver')}, {namespace('gold')})")
    try:
        from pyspark.sql import SparkSession

        # Mode local imposé dans JupyterHub (768 Mo par utilisateur) : 1 cœur, driver de 384 Mo.
        spark = (
            SparkSession.builder.master("local[1]")
            .appName(f"{GROUPE}-verify")
            .config("spark.driver.memory", "384m")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
    except Exception as exc:  # noqa: BLE001
        ko(f"Spark indisponible : {exc}")
        return
    try:
        for zone, nom in TABLES:
            complet = table(zone, nom)
            try:
                n = spark.table(complet).count()
                ok(f"{zone}.{nom} : {n}") if n > 0 else ko(f"{zone}.{nom} : 0 ligne")
            except Exception as exc:  # noqa: BLE001
                ko(f"{zone}.{nom} : {str(exc).splitlines()[0][:100]}")
    finally:
        spark.stop()


# ---------------------------------------------------------------- 5. Airflow
def verifier_airflow() -> None:
    dag_id = os.environ.get("DAG_ID", f"{GROUPE}_batch_quotidien")
    print(f"5. Dernier run Airflow ({dag_id})")
    base = os.environ.get("AIRFLOW_URL", f"{PLATEFORME}/airflow").rstrip("/")
    user = os.environ.get("AIRFLOW_USER", GROUPE)
    mdp = os.environ.get("AIRFLOW_PASSWORD")
    if not mdp:
        ko("exporter AIRFLOW_PASSWORD (compte du groupe) pour interroger l'API d'Airflow")
        return
    try:
        import requests

        # Airflow 3 : jeton JWT obtenu avec le compte, puis API REST v2.
        jeton = requests.post(f"{base}/auth/token", json={"username": user, "password": mdp},
                              timeout=10, verify=False).json()["access_token"]
        r = http_get(f"{base}/api/v2/dags/{dag_id}/dagRuns",
                     params={"order_by": "-logical_date", "limit": 1},
                     headers={"Authorization": f"Bearer {jeton}"})
        runs = r.json().get("dag_runs", [])
        if not runs:
            ko("aucun run trouvé")
            return
        run = runs[0]
        texte = f"{run.get('state')} {run.get('dag_run_id')} {run.get('logical_date')}"
        ok(texte) if run.get("state") == "success" else ko(texte)
    except Exception as exc:  # noqa: BLE001
        ko(f"API Airflow : {exc}")


# ---------------------------------------------------------------- 6. restitution
def age_dernier_indicateur() -> int | None:
    client = mongo_client()
    try:
        doc = client[mongo_db_name()]["indicateurs_temps_reel"].find_one(sort=[("computed_at", -1)])
    finally:
        client.close()
    if not doc or not doc.get("computed_at"):
        return None
    calcule = doc["computed_at"]
    if isinstance(calcule, str):
        calcule = datetime.fromisoformat(calcule.replace("Z", "+00:00"))
    if calcule.tzinfo is None:
        calcule = calcule.replace(tzinfo=timezone.utc)
    return max(0, int((datetime.now(timezone.utc) - calcule).total_seconds()))


def verifier_fraicheur() -> None:
    print("6. Fraîcheur de la restitution (< 5 min attendu)")
    if not mongo_configured():
        ko("exporter MONGO_URI (compte g5) pour lire MongoDB")
        return
    try:
        age = age_dernier_indicateur()
        if age is not None and age < 300:
            ok(f"dernier indicateur il y a {age} s")
        else:
            ko(f"âge du dernier indicateur : {age if age is not None else 'inconnu'} s")
    except Exception as exc:  # noqa: BLE001
        ko(f"MongoDB : {exc.__class__.__name__}")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--fraicheur", action="store_true", help="affiche seulement l'âge (s) du dernier indicateur")
    args = p.parse_args(argv)
    if args.fraicheur:
        age = age_dernier_indicateur()
        if age is None:
            return 1
        print(age)
        return 0

    debut = time.time()
    print(f"=== DataPulse {GROUPE} – vérification du {datetime.now().astimezone():%Y-%m-%d %H:%M:%S %Z} "
          f"(serveur partagé) ===")
    verifier_services()
    verifier_memoire()
    verifier_kafka()
    verifier_lakehouse()
    verifier_airflow()
    verifier_fraicheur()
    print(f"=== Fin : {ECHECS} problème(s), durée {time.time() - debut:.0f} s ===")
    return 0 if ECHECS == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
