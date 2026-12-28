# DataPulse – Thème T2 : Climat et agriculture au Sénégal

Plateforme Big Data de bout en bout (batch + temps réel) – Projet Big Data, Master 2 Génie Logiciel, UASZ, 2025-2026.

## Membres

| Membre | Rôle principal | Compte GitHub |
|--------|----------------|---------------|
| Cheikhna Omar Ndiaye | Socle Docker, ingestion batch, tableau de bord Metabase, proxy HTTPS, vérification, mise en ligne (étapes 1, 8, 9) | @AmzaOmar, @ndiayecheikhna05-max |
| Mamadou Bocar Mballo | Lakehouse Iceberg, traitements Spark batch, MapReduce, orchestration Airflow, qualité (étapes 3, 4, 7) | @writemanSN |
| Fatou Kasse | Producteur Kafka, streaming Spark, indicateurs croisés, MongoDB, API (étapes 2, 5, 6) | @Fatoukasse |

Responsable de l'intégration : Cheikhna Omar Ndiaye

## Architecture (résumé)

```
Sources batch ──► HDFS (bronze) ──► Spark batch ──► Iceberg silver ──► Iceberg gold ──┐
                                                                                       ├──► NoSQL ──► Tableau de bord
Source flux ──► Kafka ──► Spark Structured Streaming ──► Iceberg (bronze/silver/gold) ─┘
                                Orchestration : Airflow
```

## Prérequis

- Linux (ou WSL2), Docker et Docker Compose v2
- 16 Go de RAM conseillés en local (profil léger : < 11 Go)
- Python 3.10+ et Java 17 pour lancer les tests en local

## Installation pas à pas

```bash
git clone https://github.com/ndiayecheikhna05-max/datapulse-5.git
cd datapulse-5
cp .env.example .env        # puis remplir les vrais identifiants (jamais commités)
docker compose up -d
./verify.sh                 # ou : make verify
```

### Services et accès en local

Les interfaces ne sont ouvertes que sur `127.0.0.1` (jamais sur Internet). Sur un serveur distant :
`ssh -L 8080:localhost:8080 utilisateur@serveur`, puis ouvrir l'adresse dans le navigateur.

| Service | Rôle | Adresse locale |
|---------|------|----------------|
| `namenode` / `datanode` | HDFS : stockage du datalake | http://localhost:9870 |
| `spark-master` / `spark-worker` | Calcul Spark (batch + streaming) | http://localhost:8080 |
| `airflow-webserver` / `airflow-scheduler` | Orchestration | http://localhost:8082 |
| `kafka` / `kafdrop` | Flux temps réel / interface Kafka | http://localhost:9000/kafka |
| `postgres` | Métadonnées Airflow + catalogue Iceberg | (interne) |
| `mongodb` | Base NoSQL : indicateurs servis au tableau de bord | (interne) |
| `metabase` | Tableau de bord | http://localhost:3000 |
| `proxy` | Reverse proxy HTTPS (Caddy), seul service exposé sur Internet | https://localhost |
| `hdfs-init`, `airflow-init` | Tâches d'initialisation (s'arrêtent seules) | – |

**Catalogue Iceberg** : catalogue JDBC `lakehouse` stocké dans PostgreSQL (base `iceberg_catalog`),
données et métadonnées des tables dans HDFS (`hdfs://namenode:8020/warehouse`). C'est le catalogue
par défaut de Spark : `CREATE TABLE bronze.mesures (...)` crée directement une table Iceberg.

Le code du dépôt est monté en lecture seule dans `/opt/datapulse/<dossier>` (spark, ingestion,
mapreduce, sql, serving). En fonctionnement normal, c'est **Airflow** qui lance les jobs : son image
(`infra/airflow/Dockerfile`) contient le client Spark, et les tâches du DAG appellent simplement
`spark-submit` (le driver tourne dans `airflow-scheduler`, les calculs sur `spark-worker`).

Lancer un job à la main :

```bash
docker compose exec airflow-scheduler spark-submit /opt/datapulse/spark/batch/bronze_to_silver.py
docker compose exec spark-master /opt/spark/bin/spark-sql -e "SHOW NAMESPACES"
```

### Chargement des données

**Historique (batch)** – 46 chefs-lieux de département × heures depuis 1990 (~14,5 M lignes) :

```bash
docker compose run --rm ingestion-batch     # télécharge (Open-Meteo) puis dépose dans HDFS bronze
```

Le quota gratuit d'Open-Meteo ne permet pas de tout télécharger en un jour : le script s'arrête
quand le quota est atteint et reprend là où il s'était arrêté au lancement suivant (le DAG
Airflow le relance chaque jour). Les fichiers arrivent dans une arborescence datée par le jour
d'ingestion : `/datalake/bronze/openmeteo_archive/date=AAAA-MM-JJ/annee=AAAA/<localite>.json`.
Seuls les fichiers nouveaux ou retéléchargés sont déposés dans le dossier du jour ; relancer
la même date ne crée aucun doublon, et le job bronze → silver garde le dépôt le plus récent.

**Flux brut archivé** – le job de streaming copie chaque message Kafka tel quel (topic, partition,
offset, clé, valeur JSON) dans la table Iceberg `lakehouse.bronze.kafka_evenements_raw`.

**Flux temps réel** – le service `producer` démarre avec la plateforme et publie en continu
(15 événements/s par défaut) dans le topic `evenements` (3 partitions, clé = région).

### Mise en ligne (HTTPS)

Un seul point d'entrée : le service `proxy` (Caddy), ports 80 et 443. Caddy obtient et renouvelle
seul le certificat Let's Encrypt. Tout le reste (HDFS, PostgreSQL, Kafka…) reste interne.

1. Faire pointer un nom de domaine vers l'IP publique du serveur (ex. gratuit : DuckDNS).
2. Ouvrir uniquement les ports 22, 80 et 443 dans le pare-feu du serveur.
3. Dans `.env` : `DOMAIN=<domaine>`, `AIRFLOW_BASE_URL=https://<domaine>/airflow`, et le hash du
   mot de passe correcteur (commande indiquée dans `.env.example`).
4. `docker compose up -d`, puis ouvrir `https://<domaine>`.

| Adresse | Service | Connexion |
|---------|---------|-----------|
| `/dashboard` | Tableau de bord | compte correcteur du tableau de bord |
| `/airflow` | Airflow | compte correcteur (rôle Viewer, lecture seule) |
| `/kafka` | Kafdrop (lecture seule) | mot de passe du proxy |
| `/spark` | Interface Spark (arrêt des jobs désactivé) | mot de passe du proxy |
| `/api` | API REST (bonus) | – |

Pour tester en local : `DOMAIN=localhost` (certificat auto-signé, accepter l'avertissement).

## Déploiement sur le serveur partagé de l'UASZ (groupe g5)

La plateforme d'évaluation est le serveur de l'université (https://10.158.31.80/, réseau interne),
partagé par les groupes. Les services (HDFS, Kafka, Spark 4.1, Iceberg 1.11, Airflow 3.4,
MongoDB, Metabase) y sont déjà installés : on n'y lance pas le docker-compose.

**Principe.** Le serveur clone ce dépôt (`/opt/datapulse/groupes/g5`) après chaque `git push`
sur `main` et lance seul trois services : `ingestion/producer.py` (`producer-g5`),
`spark/streaming/streaming_job.py` (`streaming-g5`) et `api/main.py` (`api-g5`).
Tous les noms viennent de variables d'environnement lues par `common/settings.py` :

| Ressource | En local (docker-compose) | Sur le serveur (g5) |
|-----------|---------------------------|---------------------|
| Tables Iceberg | `lakehouse.bronze.…` | `lake.g5_bronze.…` (`ICEBERG_CATALOG`, `ICEBERG_NAMESPACE_PREFIX`) |
| HDFS | `/datalake/…` | `/datalake/g5/…` (`DATALAKE_DIR`) |
| Topic Kafka | `evenements` | `g5.events` (`KAFKA_TOPIC`) |
| Points de reprise | `/checkpoints/streaming` | `/datalake/g5/_checkpoints/streaming` (`CHECKPOINT_DIR`) |
| MongoDB | base `datapulse`, compte admin | base `g5`, compte g5 (`MONGO_URI`) |
| DAG | `datapulse_daily_pipeline` (Airflow 2) | `g5_batch_quotidien`, 05:00 UTC, pool `spark` (Airflow 3) |

**Airflow.** Les tâches Airflow ne reçoivent pas les variables du groupe : le fichier
`airflow/dags/g5_datapulse_dags.py` les passe lui-même. Les deux secrets sont lus dans des
Variables Airflow, à créer selon la méthode indiquée par l'enseignante : `g5_mongo_uri`
(compte MongoDB g5) et `g5_hash_salt` (sel de pseudonymisation). Trois DAG :

1. `g5_chargement_historique` (manuel) : historique ERA5 depuis 1990, 350 fichiers par run ;
   le relancer, pendant le créneau du groupe, jusqu'à ce que toutes les années soient complètes ;
2. `g5_batch_quotidien` (05:00 UTC) : ingestion du jour, silver, gold, contrôles qualité,
   supervision du streaming, chargement MongoDB ;
3. `g5_mapreduce_comparatif` (manuel) : même indicateur en Hadoop Streaming puis en Spark,
   durées affichées dans les journaux des tâches.

**Requêtes SQL** (time travel, évolution de schéma, requêtes analytiques) : notebook
`requetes_sql.ipynb` de JupyterHub, ou `python3 -m sql.executer --local sql/02_analytics_gold.sql`.

**Mémoire** (limites de la plateforme) : producteur 192 Mo, streaming 896 Mo (`local[1]`),
batch 1 exécuteur de 1 Go + driver de 512 Mo, API 192 Mo.

## Vérification

`./verify.sh` (ou `make verify`) affiche en moins de 2 minutes : services actifs, mémoire totale,
dernier message Kafka et débit, nombre de lignes par zone (bronze / silver / gold), dernier run
Airflow et fraîcheur de la restitution. Il renvoie le code 0 si tout est OK, 1 sinon.
Les services ajoutés par la partie C se vérifient avec `EXTRA_SERVICES="<service> ..." ./verify.sh`.

Sur le serveur UASZ, `./verify.sh` se lance dans un terminal JupyterLab : sans docker, il passe
automatiquement par `serving/verify_serveur.py`, qui joint les services par leur nom. Exporter
d'abord, dans le terminal seulement, `MONGO_URI` et `AIRFLOW_PASSWORD` (compte g5).

## Tests

```bash
pip install -r requirements-dev.txt
pytest tests/               # ou : make test
```

## Organisation du dépôt

| Dossier | Contenu |
|---------|---------|
| `infra/` | Configurations Hadoop, Kafka, Spark, Airflow, reverse proxy |
| `ingestion/` | Producteur Kafka, scripts ou transformations PDI (.ktr/.kjb) |
| `spark/batch/` | Jobs bronze → silver → gold |
| `spark/streaming/` | Job Spark Structured Streaming |
| `mapreduce/` | Job MapReduce comparatif + mesures |
| `sql/` | DDL Iceberg et requêtes analytiques commentées |
| `airflow/dags/` | DAG d'orchestration |
| `serving/` | Modèle de données NoSQL et scripts de chargement |
| `dashboard/` | Export du tableau de bord |
| `api/` | API REST (bonus) |
| `tests/` | Tests unitaires PySpark et contrôles qualité |

## Sources et licences

| Source | Licence |
|--------|---------|
| Open-Meteo Historical Weather API (réanalyse ERA5, depuis 1990) | CC BY 4.0 – « Weather data by Open-Meteo.com » |
| ERA5 (Copernicus Climate Change Service, ECMWF) | Licence Copernicus – « Contains modified Copernicus Climate Change Service information » |
| Open-Meteo Forecast API (prévisions toutes les 15 min) | CC BY 4.0 |
| Capteurs agricoles simulés (générateur Python du groupe) | Données synthétiques produites par le groupe |

## Usage d'outils d'IA générative

Déclaré dans l'annexe E du rapport.
