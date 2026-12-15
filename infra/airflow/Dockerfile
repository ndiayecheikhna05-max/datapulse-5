# DataPulse – image Airflow capable de lancer les jobs du projet :
#   - spark-submit (client Spark 3.5.3 via pip + Java 17) vers spark://spark-master:7077
#   - scripts d'ingestion Python (requests)
#
# Python 3.10 : même version que les workers Spark (image apache/spark sur Ubuntu 22.04).
# PySpark refuse de faire tourner du code Python si le driver et les workers n'ont pas
# la même version mineure de Python.
FROM apache/airflow:2.10.4-python3.10

ARG ICEBERG_VERSION=1.6.1
ARG SPARK_VERSION=3.5.3
ARG MAVEN=https://repo1.maven.org/maven2

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir "pyspark==${SPARK_VERSION}" "requests>=2.31" "pymongo>=4.6"

# Mêmes connecteurs que l'image Spark (Iceberg, PostgreSQL, Kafka), ajoutés au client.
# (en tant qu'airflow : PySpark est installé dans le dossier de cet utilisateur)
RUN SPARK_JARS="$(python -c 'import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
 && cd "$SPARK_JARS" \
 && for jar in \
      org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar ; do \
      curl -fsSLO "${MAVEN}/${jar}" ; \
    done \
 && chmod 644 ./*.jar

USER root
# spark-submit « maison » placé en tête du PATH : il écrit la configuration commune
# (infra/spark/spark-defaults.conf + mot de passe du catalogue lu dans l'environnement)
# puis appelle le vrai spark-submit. Les DAG peuvent donc écrire simplement `spark-submit …`.
COPY infra/spark/spark-defaults.conf /opt/datapulse-conf/spark-defaults.conf
COPY infra/airflow/spark-submit /opt/datapulse-bin/spark-submit
RUN chmod 755 /opt/datapulse-bin/spark-submit \
 && mkdir -p /opt/datapulse/data && chown -R airflow:0 /opt/datapulse \
 && chmod -R g+rwX /opt/datapulse/data
# g+rwX : le conteneur tourne avec AIRFLOW_UID (ex. 1000) et le groupe 0, comme le veut
# l'image officielle Airflow ; il doit pouvoir écrire dans le dossier de staging.

USER airflow
ENV PATH=/opt/datapulse-bin:$PATH \
    SPARK_CONF_DIR=/tmp/spark-conf \
    PYTHONPATH=/opt/datapulse \
    PYSPARK_PYTHON=python3
