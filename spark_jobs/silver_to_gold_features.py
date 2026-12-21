"""
Étape H — Silver vers Gold : table features_ml pour prédire DepDel15.

Règle suivie partout : une feature n'utilise que ce qui est connu à l'heure de la
prédiction, T = départ prévu - HORIZON minutes. Sinon le modèle « tricherait » en
apprenant sur des informations du futur (fuite de données).

  - taux sur 30 jours : jours précédents uniquement, jamais le jour même ;
  - taux sur 3 h : un vol est connu comme « en retard de 15 min » dès 15 min après
    son heure prévue, donc on ne prend que les vols prévus avant T - 15 min ;
  - retard d'un vol précédent du même avion : sa valeur s'il est parti avant T,
    sinon le retard déjà accumulé à T.

Les calculs utilisent tous les vols ; les annulés sont retirés à la fin.

Avec --mois, seul ce mois est recalculé : on lit Silver du mois et des 32 jours précédents
(les features regardent au plus 30 jours en arrière), plus le lendemain (charge de l'aéroport
autour de minuit), et on remplace uniquement ce mois dans Gold. Résultat identique à un recalcul
complet, beaucoup plus léger : c'est le mode du DAG Airflow quotidien.

Usage : python spark_jobs/silver_to_gold_features.py [--horizon 60] [--mois 2024-12]
"""
import argparse
import logging
import sys
import time

import airportsdata

from datetime import timedelta

from common import bornes_mois, build_spark, lake_path
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from schemas import GOLD_FEATURES_ML, verifier_schema

HORIZON = 60             # minutes entre la prédiction et le départ prévu
PREMIER_JOUR = "2023-01-01"  # aucun historique ce jour-là : exclu de la table
VOLS_PRECEDENTS = 12     # nombre maximal de vols précédents examinés par avion
RETARD_MAX = 360         # plafond des retards (min), pour limiter les valeurs extrêmes
JOUR_MIN = 24 * 60

log = logging.getLogger("silver_to_gold_features")


def borner(c: Column, mini: int, maxi: int) -> Column:
    return F.greatest(F.lit(mini), F.least(F.lit(maxi), c))


def ajouter_heure_utc(df: DataFrame) -> DataFrame:
    """dep_utc / arr_utc (secondes) : seules heures comparables entre aéroports."""
    fuseaux = airportsdata.load("IATA")
    codes = [r[0] for r in df.select("Origin").distinct().collect()]
    absents = [c for c in codes if c not in fuseaux]
    if absents:
        raise ValueError(f"Fuseau horaire inconnu pour : {absents}")
    tz = df.sparkSession.createDataFrame([(c, fuseaux[c]["tz"]) for c in codes], "Origin string, tz string")
    return (df.join(F.broadcast(tz), "Origin")
            .withColumn("dep_utc", F.unix_timestamp(F.to_utc_timestamp("CRSDepTime", F.col("tz"))))
            .withColumn("arr_utc", F.col("dep_utc") + F.col("CRSElapsedTime") * 60)
            .drop("tz"))


def taux_30j(df: DataFrame, cle: list[str], nom: str, globaux: DataFrame | None = None) -> DataFrame:
    """
    Taux de retard par clé sur les 30 jours précédents (jour même exclu).

    Le taux est lissé vers le taux global : une route avec 3 vols dans le mois ne doit
    pas afficher 0 % ou 100 %. Sans historique, on obtient donc le taux global.
    """
    jour = F.datediff("FlightDate", F.lit("2023-01-01"))
    w = Window.orderBy("jour").rangeBetween(-30, -1)
    if cle:
        w = Window.partitionBy(*cle).orderBy("jour").rangeBetween(-30, -1)
    t = (df.groupBy(*cle, "FlightDate")
         .agg(F.sum("DepDel15").alias("s"), F.count("DepDel15").alias("n"))
         .withColumn("jour", jour)
         .withColumns({"s30": F.coalesce(F.sum("s").over(w), F.lit(0)),
                       "n30": F.coalesce(F.sum("n").over(w), F.lit(0))}))
    if globaux is None:
        return t.select("FlightDate", (F.col("s30") / F.col("n30")).alias(nom))
    k = 50  # poids du taux global, en nombre de vols
    return (t.join(F.broadcast(globaux), "FlightDate")
            .select(*cle, "FlightDate", ((F.col("s30") + k * F.col("global_30d")) / (F.col("n30") + k)).alias(nom)))


def ajouter_historique(df: DataFrame) -> DataFrame:
    globaux = taux_30j(df, [], "global_30d")
    for cle, nom in ((["Reporting_Airline"], "carrier_delay_rate_30d"),
                     (["Origin", "Dest"], "route_delay_rate_30d"),
                     (["Origin"], "origin_delay_rate_30d"),
                     (["Dest"], "dest_delay_rate_30d")):
        df = df.join(taux_30j(df.select("FlightDate", "Reporting_Airline", "Origin", "Dest", "DepDel15"),
                              cle, nom, globaux), [*cle, "FlightDate"], "left")
    return df


def ajouter_situation_recente(df: DataFrame, horizon: int) -> DataFrame:
    """Charge de l'aéroport (programme des vols) et taux de retard des dernières heures."""
    def taux_3h(cle: str, base: str, k: int) -> Column:
        w = Window.partitionBy(cle).orderBy("dep_utc").rangeBetween(-(horizon + 180) * 60, -(horizon + 15) * 60)
        s = F.coalesce(F.sum("DepDel15").over(w), F.lit(0))
        return (s + k * F.col(base)) / (F.count("DepDel15").over(w) + k)

    charge = Window.partitionBy("Origin").orderBy("dep_utc").rangeBetween(-3600, 3600)
    return df.withColumns({
        "origin_hourly_load": F.count("*").over(charge).cast("int"),
        "origin_delay_rate_3h": taux_3h("Origin", "origin_delay_rate_30d", 5),
        "carrier_delay_rate_3h": taux_3h("Reporting_Airline", "carrier_delay_rate_30d", 20),
    })


def ajouter_rotation(df: DataFrame, horizon: int) -> DataFrame:
    """Effet cascade : ce que les vols précédents du même avion laissent prévoir."""
    w = (Window.partitionBy("Tail_Number").orderBy("dep_utc", "Flight_Number_Reporting_Airline")
         .rowsBetween(-VOLS_PRECEDENTS, -1))
    vol = F.struct("dep_utc", "arr_utc", "DepDelay", "FlightDate")
    t = F.col("dep_utc") - horizon * 60

    def retard_connu(v: Column) -> Column:
        parti = v["dep_utc"] + v["DepDelay"] * 60 <= t
        return F.when(parti, v["DepDelay"]).otherwise(F.greatest(F.lit(0), F.floor((t - v["dep_utc"]) / 60)))

    df = (df.withColumn("precedents", F.collect_list(F.when(F.col("Cancelled") == 0, vol)).over(w))
          .withColumn("prec", F.when(F.size("precedents") > 0, F.element_at("precedents", -1)))
          .withColumn("du_jour", F.filter("precedents", lambda v: v["FlightDate"] == F.col("FlightDate"))))
    escale = F.floor((F.col("dep_utc") - F.col("prec.arr_utc")) / 60)
    recent = F.col("dep_utc") - F.col("prec.dep_utc") <= JOUR_MIN * 60
    cumul = F.aggregate("du_jour", F.lit(0).cast("bigint"),
                        lambda acc, v: acc + F.greatest(F.lit(0), retard_connu(v)).cast("bigint"))
    return df.withColumns({
        # Aucun vol dans les 24 h : pas de retard à transmettre, escale « longue »
        "previous_flight_delay": F.when(recent, borner(retard_connu(F.col("prec")), -60, RETARD_MAX))
                                  .otherwise(0).cast("int"),
        "tail_cumulative_delay_today": borner(cumul, 0, 2 * RETARD_MAX).cast("int"),
        "tail_flights_today": F.size("du_jour"),
        "turnaround_min": F.coalesce(borner(escale, -60, JOUR_MIN), F.lit(JOUR_MIN)).cast("int"),
    })


def construire_features(silver: DataFrame, horizon: int) -> DataFrame:
    df = silver.select(
        "FlightDate", "CRSDepTime", "Tail_Number", "Flight_Number_Reporting_Airline", "Reporting_Airline",
        "Origin", "Dest", "Year", "Month", "DayOfWeek", "TimeOfDay", "Weekend", "IsHoliday", "Distance",
        "CRSElapsedTime", "DepDelay", "DepDel15", "Cancelled")
    df = ajouter_heure_utc(df)
    df = ajouter_historique(df)
    df = ajouter_situation_recente(df, horizon)
    df = ajouter_rotation(df, horizon)
    return (df.withColumn("dep_minute_of_day", F.hour("CRSDepTime") * 60 + F.minute("CRSDepTime"))
            .where((F.col("Cancelled") == 0) & (F.col("CRSElapsedTime") > 0) & (F.col("FlightDate") > PREMIER_JOUR))
            .select(*GOLD_FEATURES_ML.names))


def main() -> int:
    parser = argparse.ArgumentParser(description="Silver vers Gold : features ML")
    parser.add_argument("--horizon", type=int, default=HORIZON, help="minutes avant le départ prévu")
    parser.add_argument("--cible", default="features_ml", help="nom de la table Gold")
    parser.add_argument("--mois", metavar="AAAA-MM", help="ne recalculer qu'un mois (ex. 2024-12)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    logging.getLogger("py4j").setLevel(logging.WARNING)

    t0 = time.time()
    cible = lake_path("gold", args.cible)
    spark = build_spark("silver_to_gold_features")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        silver = spark.read.format("delta").load(lake_path("silver", "bts_flights"))
        ecriture = {"overwriteSchema": "true"}
        if args.mois:
            debut, fin = bornes_mois(args.mois)
            periode = f"FlightDate >= '{debut}' AND FlightDate <= '{fin}'"
            silver = silver.where(F.col("FlightDate").between(debut - timedelta(days=32), fin + timedelta(days=1)))
        gold = verifier_schema(construire_features(silver, args.horizon), GOLD_FEATURES_ML)
        if args.mois:
            gold = gold.where(periode)
            ecriture = {"replaceWhere": periode}   # seul ce mois est remplacé dans la table
        gold.write.format("delta").mode("overwrite").options(**ecriture).partitionBy("Year").save(cible)

        ecrit = spark.read.format("delta").load(cible)
        if args.mois:
            ecrit = ecrit.where(periode)
        # Le numéro de vol est un identifiant : il peut manquer (1 vol en Silver)
        a_verifier = [c for c in ecrit.columns if c != "Flight_Number_Reporting_Airline"]
        bilan = ecrit.agg(F.count("*").alias("n"), F.avg("DepDel15").alias("taux"),
                          *[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in a_verifier]).first()
    finally:
        spark.stop()

    nuls = {c: bilan[c] for c in a_verifier if bilan[c]}
    log.info("Gold%s : %s vols, %d colonnes, %.1f %% de retards, horizon %d min, en %.1f min",
             f" ({args.mois})" if args.mois else "", f"{bilan['n']:,}", len(GOLD_FEATURES_ML), bilan["taux"] * 100, args.horizon, (time.time() - t0) / 60)
    log.info("Table : %s", cible)
    if nuls:
        log.error("Valeurs nulles dans les features : %s", nuls)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
