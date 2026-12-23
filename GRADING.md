# GRADING – Groupe 5 (g5) – Thème T2 (Climat et agriculture au Sénégal)

Plateforme déployée sur le serveur partagé de l'UASZ (réseau interne), selon les conventions
DataPulse : espace `g5` (HDFS `/datalake/g5`, tables `lake.g5_*`, topic `g5.events`,
base MongoDB `g5`, DAG `g5_*`).

## Accès (identifiants : annexe confidentielle du rapport)

Point d'entrée HTTPS unique : **https://10.158.31.80/** (installer le certificat racine proposé
en bas de la page d'accueil).

| Interface | URL | Compte | Rubriques |
|-----------|-----|--------|-----------|
| Tableau de bord (Metabase) | https://10.158.31.80/metabase/ – collection « Groupe 5 » | `g5eM@datapulse.local` | R6, R9 |
| Airflow | https://10.158.31.80/airflow/ – DAG `g5_batch_quotidien` (tag `g5`) | `g5` | R2, R8 |
| Kafka (Kafdrop, lecture seule) | https://10.158.31.80/kafka/ – topic `g5.events` | compte de la plateforme | R3 |
| Spark | https://10.158.31.80/spark/ | compte de la plateforme | R5 |
| HDFS | https://10.158.31.80:9871/ – dossier `/datalake/g5` | compte de la plateforme | R2, R4 |
| Journaux des services | https://10.158.31.80/logs/ – `producer-g5`, `streaming-g5`, `api-g5` | `g5` | R3, R6 |
| Notebooks (requêtes SQL) | https://10.158.31.80/jupyter/ | `g5eM` | R4, R5 |
| API (bonus) | https://10.158.31.80/g5/api/health – documentation : `/g5/api/docs` | – | Bonus |

## Dernière sortie de verify.sh (horodatée)

À lancer dans un terminal JupyterLab, depuis le dépôt cloné (le mot de passe est saisi, jamais enregistré) :

```bash
export MONGO_URI='<compte g5, voir annexe>'  AIRFLOW_PASSWORD='<compte g5, voir annexe>'
./verify.sh
```

```
<copier la sortie ici>
```

## Requêtes de vérification (résultat attendu)

À lancer dans JupyterHub (notebook `requetes_sql.ipynb`, groupe `g5`) ou avec
`python3 -m sql.executer --local sql/03_iceberg_time_travel.sql` :

1. `SHOW TABLES IN lake.g5_gold;` -> dim_temps, dim_localite, dim_variable, fait_mesure_meteo, indicateurs_…
2. `SELECT COUNT(*) FROM lake.g5_gold.fait_mesure_meteo;` -> plus de 5 millions de lignes
3. `SELECT snapshot_id, committed_at FROM lake.g5_gold.fait_mesure_meteo.snapshots;` -> au moins 2 instantanés
4. `SELECT COUNT(*) FROM lake.g5_gold.fait_mesure_meteo VERSION AS OF <snapshot_id>;` -> time travel
5. `SELECT motif_rejet, COUNT(*) FROM lake.g5_silver.quarantaine GROUP BY motif_rejet;` -> lignes rejetées et motif
6. Requête NoSQL (MongoDB, base `g5`) : `db.indicateurs_temps_reel.find().sort({computed_at: -1}).limit(1)`
   -> dernier indicateur de moins de 5 min (ou `serving/fraicheur.sh`, qui affiche son âge en secondes)

## Où trouver chaque exigence

| Exigence | Fichier(s) |
|----------|------------|
| Réglages du groupe (espace g5) | `common/settings.py` (variables d'environnement de la plateforme) |
| Socle Docker local, profil léger | `docker-compose.yml`, `infra/`, `tests/test_infra.py` |
| Accès HTTPS unique | plateforme UASZ (local : `infra/proxy/Caddyfile`) |
| Étape 1 – Ingestion batch | `ingestion/openmeteo_archive.py`, `ingestion/hdfs_bronze.py` |
| Étape 2 – Ingestion temps réel | `ingestion/producer.py` (service `producer-g5`) |
| Étape 3 – Lakehouse Iceberg | `sql/01_ddl_iceberg.sql`, `spark/batch/lakehouse_ddl.py` |
| Étape 4 – Traitements batch | `spark/batch/`, `mapreduce/`, `sql/02_analytics_gold.sql` |
| Time travel / évolution de schéma | `sql/03_iceberg_time_travel.sql`, `sql/04_iceberg_schema_evolution.sql`, `sql/executer.py` |
| Étape 5 – Temps réel | `spark/streaming/main.py` (service `streaming-g5`), `spark/streaming/streaming_job.py` |
| Étape 6 – Restitution | `serving/` (MongoDB, base `g5`) |
| Étape 7 – Orchestration | `airflow/dags/g5_datapulse_dags.py` (serveur), `airflow/dags/datapulse_daily_dag.py` (local) |
| Étape 8 – Visualisation | `dashboard/` (Metabase, collection « Groupe 5 ») |
| Étape 9 – Vérification | `verify.sh` (+ `serving/verify_serveur.py` sur le serveur), `tests/` |
