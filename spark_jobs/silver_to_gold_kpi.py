"""
Étape I — Silver vers Gold : tables d'indicateurs (KPI) pour le dashboard Superset.

Le dashboard ne doit pas relire 13,9 millions de vols à chaque clic : on calcule ici,
une fois, des tables résumées (quelques milliers de lignes chacune).

Définitions communes :
  - vols          : vols programmés, annulés compris ;
  - vols_operes   : vols non annulés ;
  - taux_retard   : part des vols opérés partis avec 15 min de retard ou plus (DepDel15) ;
  - retard_moyen  : retard moyen au départ des vols opérés, les avances comptant pour 0 ;
  - taux_annulation : annulations / vols programmés.

Les 5 causes de retard ne sont déclarées que pour les vols arrivés avec 15 min de
retard ou plus (ArrDel15 = 1) : kpi_delay_causes ne porte donc que sur ces vols.

Usage : python spark_jobs/silver_to_gold_kpi.py
"""
import logging
import sys
import time

import airportsdata

from common import build_spark, lake_path
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

log = logging.getLogger("silver_to_gold_kpi")

# Codes IATA des 15 compagnies présentes dans les données 2023-2024
COMPAGNIES = {
    "9E": "Endeavor Air", "AA": "American Airlines", "AS": "Alaska Airlines", "B6": "JetBlue Airways",
    "DL": "Delta Air Lines", "F9": "Frontier Airlines", "G4": "Allegiant Air", "HA": "Hawaiian Airlines",
    "MQ": "Envoy Air", "NK": "Spirit Airlines", "OH": "PSA Airlines", "OO": "SkyWest Airlines",
    "UA": "United Airlines", "WN": "Southwest Airlines", "YX": "Republic Airways",
}
CAUSES = {"CarrierDelay": "Compagnie", "WeatherDelay": "Météo", "NASDelay": "Système aérien (NAS)",
          "SecurityDelay": "Sécurité", "LateAircraftDelay": "Avion arrivé en retard"}
TABLES = ["kpi_carrier_monthly", "kpi_airport_monthly", "kpi_route_monthly", "kpi_daily", "kpi_weekday_hour",
          "kpi_delay_causes"]
# Tables dont les totaux (vols, annulations, retards) doivent être égaux à ceux de Silver
TABLES_TOTAUX = TABLES[:5]
JOURS = {1: "1-Lundi", 2: "2-Mardi", 3: "3-Mercredi", 4: "4-Jeudi", 5: "5-Vendredi", 6: "6-Samedi", 7: "7-Dimanche"}


def indicateurs() -> list:
    """Agrégats communs à toutes les tables, sur un groupe de vols."""
    opere = F.col("Cancelled") == 0
    return [
        F.count(F.lit(1)).alias("vols"),
        F.sum(opere.cast("int")).alias("vols_operes"),
        F.sum(F.when(opere, F.col("DepDel15"))).alias("vols_retard"),
        F.round(F.avg(F.when(opere, F.col("DepDel15"))), 4).alias("taux_retard"),
        F.round(F.avg(F.when(opere, F.greatest(F.col("DepDelay"), F.lit(0)))), 2).alias("retard_moyen_min"),
        F.sum("Cancelled").alias("annulations"),
        F.round(F.avg("Cancelled"), 4).alias("taux_annulation"),
    ]


def noms_compagnies(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(list(COMPAGNIES.items()), "Reporting_Airline string, carrier_name string")


def aeroports(spark: SparkSession, codes: list) -> DataFrame:
    """Nom, ville et coordonnées GPS des aéroports, pour la carte du dashboard."""
    infos = airportsdata.load("IATA")
    lignes = [(c, infos[c]["name"], infos[c]["lat"], infos[c]["lon"]) if c in infos else (c, None, None, None)
              for c in codes]
    return spark.createDataFrame(lignes, "Origin string, airport_name string, latitude double, longitude double")


def construire(spark: SparkSession, silver: DataFrame) -> dict:
    mois = ["Year", "Month"]
    kpi = {}

    kpi["kpi_carrier_monthly"] = (silver.groupBy(*mois, "Reporting_Airline").agg(*indicateurs())
                                  .join(F.broadcast(noms_compagnies(spark)), "Reporting_Airline", "left"))

    par_aeroport = silver.groupBy(*mois, "Origin").agg(
        *indicateurs(), F.first("OriginCityName").alias("city"), F.first("OriginState").alias("state"))
    codes = [r[0] for r in par_aeroport.select("Origin").distinct().collect()]
    kpi["kpi_airport_monthly"] = par_aeroport.join(F.broadcast(aeroports(spark, codes)), "Origin", "left")

    kpi["kpi_route_monthly"] = (silver.groupBy(*mois, "Origin", "Dest").agg(*indicateurs())
                                .withColumn("route", F.concat_ws("-", "Origin", "Dest")))

    # Tendance : moyennes sur les 7 jours se terminant à la date (le jour compris)
    sept_jours = Window.orderBy("FlightDate").rowsBetween(-6, 0)
    kpi["kpi_daily"] = (silver.groupBy("FlightDate", *mois, "DayOfWeek").agg(*indicateurs())
                        .withColumn("taux_retard_7j",
                                    F.round(F.sum("vols_retard").over(sept_jours)
                                            / F.sum("vols_operes").over(sept_jours), 4))
                        .withColumn("vols_7j", F.round(F.avg("vols").over(sept_jours), 1)))

    # Heatmap jour de semaine × heure de départ prévue (heure locale de l'aéroport), par compagnie
    # pour que le filtre « compagnie » du dashboard s'applique aussi à ce graphique
    jours = F.create_map(*[F.lit(x) for kv in JOURS.items() for x in kv])
    kpi["kpi_weekday_hour"] = (
        silver.withColumn("heure_depart", F.hour("CRSDepTime"))
        .groupBy(*mois, "Reporting_Airline", "DayOfWeek", "heure_depart").agg(*indicateurs())
        .withColumn("jour_semaine", jours[F.col("DayOfWeek")])
        .join(F.broadcast(noms_compagnies(spark)), "Reporting_Airline", "left"))

    # Causes : format long (une ligne par cause), pratique pour les camemberts et barres empilées
    en_retard = silver.where(F.col("ArrDel15") == 1)
    par_cause = en_retard.groupBy(*mois, "Reporting_Airline").agg(
        F.count(F.lit(1)).alias("vols_retard_arrivee"), *[F.sum(c).alias(c) for c in CAUSES])
    pile = ", ".join(f"'{c}', {c}" for c in CAUSES)
    total = Window.partitionBy(*mois, "Reporting_Airline")
    kpi["kpi_delay_causes"] = (
        par_cause.select(*mois, "Reporting_Airline", "vols_retard_arrivee",
                         F.expr(f"stack({len(CAUSES)}, {pile}) as (cause_code, minutes)"))
        .withColumn("cause", F.create_map(*[F.lit(x) for kv in CAUSES.items() for x in kv])[F.col("cause_code")])
        .withColumn("part", F.round(F.col("minutes") / F.sum("minutes").over(total), 4))
        .join(F.broadcast(noms_compagnies(spark)), "Reporting_Airline", "left"))
    return kpi


def verifier(spark: SparkSession, silver: DataFrame) -> None:
    """Contrôles de cohérence et requête de validation du cahier des charges, en Spark SQL."""
    for t in TABLES:
        spark.read.format("delta").load(lake_path("gold", t)).createOrReplaceTempView(t)
    silver.createOrReplaceTempView("silver")

    # Retards comptés sur les vols opérés : quelques vols partis en retard puis annulés sont exclus
    attendu = silver.agg(F.count(F.lit(1)), F.sum("Cancelled"),
                         F.sum(F.when(F.col("Cancelled") == 0, F.col("DepDel15")))).first()
    for t in TABLES_TOTAUX:
        obtenu = spark.sql(f"SELECT sum(vols), sum(annulations), sum(vols_retard) FROM {t}").first()
        if tuple(obtenu) != tuple(attendu):
            raise ValueError(f"{t} : totaux {tuple(obtenu)} différents de Silver {tuple(attendu)}")
    minutes = silver.where("ArrDel15 = 1").agg(*[F.sum(c) for c in CAUSES]).first()
    if spark.sql("SELECT sum(minutes) FROM kpi_delay_causes").first()[0] != sum(minutes):
        raise ValueError("kpi_delay_causes : total des minutes différent de Silver")
    log.info("Totaux identiques à Silver : %d vols, %d annulations, %d retards", *attendu)

    top = spark.sql("""
        SELECT Reporting_Airline, carrier_name, sum(vols_operes) AS vols,
               round(sum(vols_retard) / sum(vols_operes) * 100, 1) AS pct_retard
        FROM kpi_carrier_monthly WHERE Year = 2024
        GROUP BY Reporting_Airline, carrier_name ORDER BY pct_retard DESC LIMIT 5""").collect()
    log.info("Top 5 des compagnies les plus en retard en 2024 :")
    for r in top:
        log.info("  %-3s %-20s %9d vols  %5.1f %% de retards", *r)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    t0 = time.time()
    spark = build_spark("silver_to_gold_kpi")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        silver = spark.read.format("delta").load(lake_path("silver", "bts_flights")).cache()
        for nom, df in construire(spark, silver).items():
            df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
                .save(lake_path("gold", nom))
            log.info("%-20s %7d lignes", nom, spark.read.format("delta").load(lake_path("gold", nom)).count())
        verifier(spark, silver)
    finally:
        spark.stop()
    log.info("Terminé en %.1f min", (time.time() - t0) / 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
