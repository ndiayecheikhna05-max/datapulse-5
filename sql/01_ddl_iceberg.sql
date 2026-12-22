-- B1 : DDL des tables Iceberg (catalogue `lakehouse`, zones bronze, silver, gold)
-- Exécution : spark-sql -f sql/01_ddl_iceberg.sql

CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;
CREATE NAMESPACE IF NOT EXISTS lakehouse.silver;
CREATE NAMESPACE IF NOT EXISTS lakehouse.gold;

-- ============================================================================
-- ZONE BRONZE : données brutes (archives Open-Meteo + flux Kafka brut)
-- ============================================================================

CREATE TABLE IF NOT EXISTS lakehouse.bronze.openmeteo_archive_raw (
    annee               INT,
    localite_code       STRING,
    region              STRING,
    latitude            DOUBLE,
    longitude           DOUBLE,
    raw_json            STRING,
    ingested_at         TIMESTAMP
)
USING iceberg
PARTITIONED BY (annee, localite_code);

-- Archive immuable du flux Kafka brut (topic `evenements`)
CREATE TABLE IF NOT EXISTS lakehouse.bronze.kafka_evenements_raw (
    topic               STRING,
    partition_id        INT,
    kafka_offset        BIGINT,
    kafka_ts            TIMESTAMP,
    message_key         STRING,
    raw_value           STRING,
    ingested_at         TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(kafka_ts));

-- ============================================================================
-- ZONE SILVER : données nettoyées, typées, dédoublonnées et pseudonymisées
-- ============================================================================

CREATE TABLE IF NOT EXISTS lakehouse.silver.mesures_meteo (
    mesure_id           STRING,
    source              STRING,
    ts_event            TIMESTAMP,
    region              STRING,
    localite_code       STRING,
    temperature_c       DOUBLE,
    humidite_air_pct    DOUBLE,
    precipitation_mm    DOUBLE,
    vent_kmh            DOUBLE,
    evapotranspiration_mm DOUBLE,
    humidite_sol_m3m3   DOUBLE,
    processed_at        TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(ts_event), region);

CREATE TABLE IF NOT EXISTS lakehouse.silver.mesures_capteurs (
    event_id            STRING,
    source              STRING,
    ts_event            TIMESTAMP,
    region              STRING,
    localite_code       STRING,
    parcelle_id         STRING,
    agriculteur_id      STRING COMMENT 'Pseudonymisé SHA-256 salé (loi sénégalaise 2008-12)',
    culture             STRING,
    temperature_c       DOUBLE,
    humidite_air_pct    DOUBLE,
    humidite_sol_m3m3   DOUBLE,
    precipitation_mm    DOUBLE,
    vent_kmh            DOUBLE,
    processed_at        TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(ts_event), region);

-- Table de quarantaine pour les lignes rejetées (valeurs manquantes ou hors bornes)
CREATE TABLE IF NOT EXISTS lakehouse.silver.quarantaine (
    source              STRING,
    raw_payload         STRING,
    motif_rejet         STRING,
    rejected_at         TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(rejected_at), source);

-- ============================================================================
-- ZONE GOLD : schéma en étoile + indicateurs batch et temps réel
-- ============================================================================

CREATE TABLE IF NOT EXISTS lakehouse.gold.dim_temps (
    temps_id            STRING,
    ts_heure            TIMESTAMP,
    date_jour           DATE,
    heure               INT,
    jour                INT,
    mois                INT,
    annee               INT,
    saison              STRING COMMENT 'hivernage (juin-oct) ou saison_seche (nov-mai)',
    est_hivernage       BOOLEAN
)
USING iceberg
PARTITIONED BY (annee);

CREATE TABLE IF NOT EXISTS lakehouse.gold.dim_localite (
    localite_id         STRING,
    localite_code       STRING,
    ville               STRING,
    departement         STRING,
    region              STRING,
    latitude            DOUBLE,
    longitude           DOUBLE,
    chef_lieu_region    BOOLEAN
)
USING iceberg
PARTITIONED BY (region);

CREATE TABLE IF NOT EXISTS lakehouse.gold.dim_variable (
    variable_id         STRING,
    code_variable       STRING,
    libelle             STRING,
    unite               STRING,
    source_type         STRING
)
USING iceberg;

CREATE TABLE IF NOT EXISTS lakehouse.gold.fait_mesure_meteo (
    mesure_id           STRING,
    temps_id            STRING,
    localite_id         STRING,
    ts_event            TIMESTAMP,
    region              STRING,
    source              STRING,
    temperature_c       DOUBLE,
    humidite_air_pct    DOUBLE,
    precipitation_mm    DOUBLE,
    vent_kmh            DOUBLE,
    evapotranspiration_mm DOUBLE,
    humidite_sol_m3m3   DOUBLE
)
USING iceberg
PARTITIONED BY (days(ts_event), region);

CREATE TABLE IF NOT EXISTS lakehouse.gold.indicateurs_mensuels_region (
    annee               INT,
    mois                INT,
    region              STRING,
    temp_moyenne_c      DOUBLE,
    temp_max_c          DOUBLE,
    cumul_pluie_mm      DOUBLE,
    nb_jours_sup_40c    BIGINT,
    humidite_moyenne_pct DOUBLE
)
USING iceberg
PARTITIONED BY (annee, region);

CREATE TABLE IF NOT EXISTS lakehouse.gold.indicateurs_hivernage (
    annee               INT,
    region              STRING,
    cumul_pluie_hivernage_mm DOUBLE,
    nb_jours_pluie      BIGINT,
    temp_moy_hivernage_c DOUBLE
)
USING iceberg
PARTITIONED BY (annee);

CREATE TABLE IF NOT EXISTS lakehouse.gold.normales_1990_2020 (
    localite_code       STRING,
    region              STRING,
    mois                INT,
    heure               INT,
    temp_normale_c      DOUBLE,
    pluie_normale_mm    DOUBLE,
    humidite_normale_pct DOUBLE
)
USING iceberg
PARTITIONED BY (region);

-- Écrite par le job de streaming (spark/streaming/streaming_job.py, même schéma).
-- Indicateurs 1 à 7 de la fiche de cadrage v2 : température et pluie viennent d'Open-Meteo,
-- l'humidité du sol des capteurs simulés ; écarts calculés contre les normales ERA5.
CREATE TABLE IF NOT EXISTS lakehouse.gold.indicateurs_temps_reel (
    window_start                      TIMESTAMP,
    window_end                        TIMESTAMP,
    region                            STRING,
    ts_derniere_prevision             TIMESTAMP,
    temp_actuelle_c                   DOUBLE,
    temp_max_1h_c                     DOUBLE,
    pluie_1h_mm                       DOUBLE,
    humidite_air_actuelle_pct         DOUBLE,
    humidite_sol_moyenne              DOUBLE,
    nb_alertes_secheresse             BIGINT,
    nb_evenements                     BIGINT,
    temp_hist_moyenne_c               DOUBLE,
    humidite_air_hist_moyenne_pct     DOUBLE,
    ecart_temp_historique_c           DOUBLE,
    ecart_humidite_air_historique_pct DOUBLE,
    statut_anomalie_climatique        STRING,
    computed_at                       TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(window_start));

-- ============================================================================
-- ÉCRITURE DES JOBS BATCH : regrouper les lignes par partition avant d'écrire
-- ============================================================================
-- Sans ordre d'écriture, Iceberg ouvre un fichier Parquet par partition en même temps
-- (FanoutWriter) : une année de silver = ~5 000 partitions (jour x région), soit des
-- milliers de tampons de compression et un OutOfMemoryError de l'executor.
-- Ici, Spark répartit par partition puis trie localement : un seul fichier ouvert à la
-- fois par tâche, et le tri déborde sur disque si la mémoire manque.
-- (Le streaming écrit ses tables avec l'option fanout-enabled : peu de partitions par micro-batch.)
ALTER TABLE lakehouse.bronze.openmeteo_archive_raw WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY annee, localite_code;
ALTER TABLE lakehouse.silver.mesures_meteo WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY ts_event, localite_code;
ALTER TABLE lakehouse.silver.mesures_capteurs WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY ts_event;
ALTER TABLE lakehouse.silver.quarantaine WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY rejected_at;
ALTER TABLE lakehouse.gold.fait_mesure_meteo WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY ts_event;
ALTER TABLE lakehouse.gold.dim_temps WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY annee;
ALTER TABLE lakehouse.gold.indicateurs_mensuels_region WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY annee, region;
