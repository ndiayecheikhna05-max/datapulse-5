"""B3 – Job PySpark silver -> gold en schéma en étoile et indicateurs batch.

Dimensions :
  - dim_temps (heure, jour, mois, saison, est_hivernage)
  - dim_localite (ville, département, région, latitude, longitude, chef_lieu_region)
  - dim_variable (métadonnées des variables climatiques et capteurs)

Table de faits :
  - fait_mesure_meteo

Indicateurs batch :
  - indicateurs_mensuels_region (moyennes mensuelles, cumul pluie, jours > 40 °C)
  - indicateurs_hivernage (cumul de pluie de juin à octobre)
  - normales_1990_2020 (référentiel climatique 1990-2020 par localité, mois, heure)
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.settings import configure_spark, datalake_path, table
from spark.batch.lakehouse_ddl import ensure_lakehouse_tables


MOIS_HIVERNAGE = [6, 7, 8, 9, 10]


def build_dim_temps(df_meteo: DataFrame) -> DataFrame:
    """Construit la dimension temps avec détection de l'hivernage (juin à octobre au Sénégal)."""
    heures = df_meteo.select(F.date_trunc("hour", F.col("ts_event")).alias("ts_heure")).distinct()
    return (
        heures.withColumn("temps_id", F.date_format(F.col("ts_heure"), "yyyyMMddHH"))
        .withColumn("date_jour", F.to_date(F.col("ts_heure")))
        .withColumn("heure", F.hour(F.col("ts_heure")))
        .withColumn("jour", F.dayofmonth(F.col("ts_heure")))
        .withColumn("mois", F.month(F.col("ts_heure")))
        .withColumn("annee", F.year(F.col("ts_heure")))
        .withColumn("est_hivernage", F.col("mois").isin(MOIS_HIVERNAGE))
        .withColumn(
            "saison",
            F.when(F.col("est_hivernage"), F.lit("hivernage")).otherwise(F.lit("saison_seche")),
        )
        .select("temps_id", "ts_heure", "date_jour", "heure", "jour", "mois", "annee", "saison", "est_hivernage")
    )


def build_dim_localite(df_localites: DataFrame) -> DataFrame:
    """Construit la dimension localité à partir du référentiel des 46 chefs-lieux."""
    return (
        df_localites.select(
            F.sha2(F.col("code"), 256).alias("localite_id"),
            F.col("code").alias("localite_code"),
            F.col("localite").alias("ville"),
            F.col("localite").alias("departement"),
            F.col("region"),
            F.col("latitude").cast("double"),
            F.col("longitude").cast("double"),
            (F.col("chef_lieu_region").cast("int") == 1).alias("chef_lieu_region"),
        )
        .dropDuplicates(["localite_code"])
    )


def build_dim_variable(spark: SparkSession) -> DataFrame:
    """Construit la 3e dimension : catalogue des variables observées."""
    rows = [
        ("VAR-TEMP", "temperature_c", "Température à 2m", "°C", "meteo/capteur"),
        ("VAR-HUM", "humidite_air_pct", "Humidité relative à 2m", "%", "meteo/capteur"),
        ("VAR-PLUIE", "precipitation_mm", "Précipitations horaires", "mm", "meteo/capteur"),
        ("VAR-VENT", "vent_kmh", "Vitesse du vent à 10m", "km/h", "meteo/capteur"),
        ("VAR-ET0", "evapotranspiration_mm", "Évapotranspiration FAO ET0", "mm", "meteo"),
        ("VAR-SOL", "humidite_sol_m3m3", "Humidité volumique du sol", "m³/m³", "meteo/capteur"),
    ]
    return spark.createDataFrame(
        rows, ["variable_id", "code_variable", "libelle", "unite", "source_type"]
    )


def build_fait_mesure_meteo(
    df_meteo: DataFrame, df_dim_temps: DataFrame, df_dim_localite: DataFrame
) -> DataFrame:
    """Construit la table de faits `fait_mesure_meteo` reliée aux dimensions."""
    m = df_meteo.withColumn("ts_heure_join", F.date_trunc("hour", F.col("ts_event")))
    joined = (
        m.join(df_dim_temps, m["ts_heure_join"] == df_dim_temps["ts_heure"], "inner")
        .join(df_dim_localite, m["localite_code"] == df_dim_localite["localite_code"], "inner")
    )
    return joined.select(
        m["mesure_id"],
        df_dim_temps["temps_id"],
        df_dim_localite["localite_id"],
        m["ts_event"],
        df_dim_localite["region"],
        m["source"],
        m["temperature_c"],
        m["humidite_air_pct"],
        m["precipitation_mm"],
        m["vent_kmh"],
        m["evapotranspiration_mm"],
        m["humidite_sol_m3m3"],
    )


def compute_monthly_indicators(df_fact: DataFrame, df_dim_temps: DataFrame) -> DataFrame:
    """Calcule les moyennes mensuelles, le cumul de pluie et le nombre de jours > 40 °C."""
    enriched = df_fact.join(
        df_dim_temps.select("temps_id", "annee", "mois", "date_jour"), on="temps_id", how="inner"
    )
    daily_max = enriched.groupBy("annee", "mois", "region", "date_jour").agg(
        F.max("temperature_c").alias("temp_max_jour")
    )
    hot_days = (
        daily_max.filter(F.col("temp_max_jour") > 40.0)
        .groupBy("annee", "mois", "region")
        .agg(F.count("*").alias("nb_jours_sup_40c"))
    )
    monthly = enriched.groupBy("annee", "mois", "region").agg(
        F.avg("temperature_c").alias("temp_moyenne_c"),
        F.max("temperature_c").alias("temp_max_c"),
        F.sum("precipitation_mm").alias("cumul_pluie_mm"),
        F.avg("humidite_air_pct").alias("humidite_moyenne_pct"),
    )
    return (
        monthly.join(hot_days, on=["annee", "mois", "region"], how="left")
        .withColumn("nb_jours_sup_40c", F.coalesce(F.col("nb_jours_sup_40c"), F.lit(0)))
        .select(
            "annee",
            "mois",
            "region",
            "temp_moyenne_c",
            "temp_max_c",
            "cumul_pluie_mm",
            "nb_jours_sup_40c",
            "humidite_moyenne_pct",
        )
    )


def compute_hivernage_rainfall(df_fact: DataFrame, df_dim_temps: DataFrame) -> DataFrame:
    """Calcule le cumul de pluie de l'hivernage (juin-octobre) par année et région."""
    hiv = df_fact.join(
        df_dim_temps.filter(F.col("est_hivernage")).select("temps_id", "annee", "date_jour"),
        on="temps_id",
        how="inner",
    )
    rainy_days = (
        hiv.groupBy("annee", "region", "date_jour")
        .agg(F.sum("precipitation_mm").alias("pluie_jour"))
        .filter(F.col("pluie_jour") > 0.1)
        .groupBy("annee", "region")
        .agg(F.count("*").alias("nb_jours_pluie"))
    )
    agg = hiv.groupBy("annee", "region").agg(
        F.sum("precipitation_mm").alias("cumul_pluie_hivernage_mm"),
        F.avg("temperature_c").alias("temp_moy_hivernage_c"),
    )
    return (
        agg.join(rainy_days, on=["annee", "region"], how="left")
        .withColumn("nb_jours_pluie", F.coalesce(F.col("nb_jours_pluie"), F.lit(0)))
        .select("annee", "region", "cumul_pluie_hivernage_mm", "nb_jours_pluie", "temp_moy_hivernage_c")
    )


def compute_normals_1990_2020(
    df_fact: DataFrame, df_dim_temps: DataFrame, df_dim_localite: DataFrame
) -> DataFrame:
    """Calcule les normales climatiques 1990-2020 par localité, mois et heure."""
    base = (
        df_fact.join(
            df_dim_temps.filter((F.col("annee") >= 1990) & (F.col("annee") <= 2020)).select(
                "temps_id", "mois", "heure"
            ),
            on="temps_id",
            how="inner",
        )
        .join(df_dim_localite.select("localite_id", "localite_code"), on="localite_id", how="inner")
    )
    return base.groupBy("localite_code", "region", "mois", "heure").agg(
        F.avg("temperature_c").alias("temp_normale_c"),
        F.avg("precipitation_mm").alias("pluie_normale_mm"),
        F.avg("humidite_air_pct").alias("humidite_normale_pct"),
    )


DEFAULT_LOCALITES_PATH = datalake_path("ref", "localites.csv")


def run_silver_to_gold(spark: SparkSession, localites_csv: str = DEFAULT_LOCALITES_PATH) -> None:
    """Exécution cluster : alimente les dimensions, la table de faits et les indicateurs gold.

    Le référentiel des localités est lu dans HDFS (déposé par le service hdfs-init).
    """
    df_meteo = spark.table(table("silver", "mesures_meteo"))
    df_loc_csv = spark.read.option("header", "true").csv(localites_csv)

    dim_temps = build_dim_temps(df_meteo)
    dim_loc = build_dim_localite(df_loc_csv)
    dim_var = build_dim_variable(spark)
    fait = build_fait_mesure_meteo(df_meteo, dim_temps, dim_loc)

    dim_temps.writeTo(table("gold", "dim_temps")).overwritePartitions()
    dim_loc.writeTo(table("gold", "dim_localite")).overwritePartitions()
    dim_var.writeTo(table("gold", "dim_variable")).overwritePartitions()
    fait.writeTo(table("gold", "fait_mesure_meteo")).overwritePartitions()

    compute_monthly_indicators(fait, dim_temps).writeTo(table("gold", "indicateurs_mensuels_region")).overwritePartitions()
    compute_hivernage_rainfall(fait, dim_temps).writeTo(table("gold", "indicateurs_hivernage")).overwritePartitions()
    compute_normals_1990_2020(fait, dim_temps, dim_loc).writeTo(table("gold", "normales_1990_2020")).overwritePartitions()


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Job PySpark silver -> gold")
    parser.add_argument("--localites", default=DEFAULT_LOCALITES_PATH, help="Chemin HDFS ou file:/// vers localites.csv")
    args = parser.parse_args()
    spark_session = SparkSession.builder.appName("datapulse-silver-to-gold").getOrCreate()
    configure_spark(spark_session)
    try:
        ensure_lakehouse_tables(spark_session)  # tables gold présentes même sur une plateforme neuve
        run_silver_to_gold(spark_session, localites_csv=args.localites)
    finally:
        spark_session.stop()
