"""
Étape J — Ajoute la météo du départ et de l'arrivée à features_ml.

Lit bronze/weather (scripts/fetch_weather.py) et écrit gold/features_ml_meteo, sans
modifier features_ml : on peut ainsi comparer les modèles avec et sans météo.

La météo est celle de l'heure UTC la plus proche du départ prévu (origine) et de
l'arrivée prévue (destination). Les aéroports hors du top 50 reçoivent une valeur
médiane et sont signalés par origin_meteo / dest_meteo = false.

Avec --mois, seul ce mois est rejoint et remplacé dans gold/features_ml_meteo (DAG quotidien).

Usage : python spark_jobs/join_weather.py [--mois 2024-12]
"""
import argparse
import logging
import sys
import time

from common import bornes_mois, build_spark, lake_path
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from silver_to_gold_features import ajouter_heure_utc

MESURES = ["wind_speed_10m", "wind_gusts_10m", "precipitation", "visibility", "temperature_2m"]

log = logging.getLogger("join_weather")


def type_de_temps(code: Column) -> Column:
    """Regroupe les codes météo WMO en quelques catégories."""
    return (F.when(code.isNull(), "inconnu")
            .when(code <= 1, "clair")
            .when(code <= 3, "nuageux")
            .when(code.isin(45, 48), "brouillard")
            .when(code.isin(56, 57, 66, 67), "pluie_verglacante")
            .when(code.isin(71, 73, 75, 77, 85, 86), "neige")
            .when(code >= 95, "orage")
            .otherwise("pluie"))


def joindre(vols: DataFrame, meteo: DataFrame, aeroport: str, secondes: str, prefixe: str, medianes: dict) -> DataFrame:
    m = meteo.select(F.col("airport").alias(aeroport), "heure",
                     *[F.col(c).alias(f"{prefixe}_{c}") for c in (*MESURES, "weather_code")])
    df = (vols.withColumn("heure", F.round(F.col(secondes) / 3600).cast("long"))
          .join(F.broadcast(m), [aeroport, "heure"], "left").drop("heure"))
    return (df.withColumn(f"{prefixe}_meteo", F.col(f"{prefixe}_weather_code").isNotNull())
            .withColumn(f"{prefixe}_weather", type_de_temps(F.col(f"{prefixe}_weather_code")))
            .drop(f"{prefixe}_weather_code")
            .fillna({f"{prefixe}_{c}": medianes[c] for c in MESURES}))


def main() -> int:
    parser = argparse.ArgumentParser(description="Gold features_ml + météo -> features_ml_meteo")
    parser.add_argument("--mois", metavar="AAAA-MM", help="ne traiter qu'un mois (ex. 2024-12)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    t0 = time.time()
    spark = build_spark("join_weather")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        meteo = (spark.read.parquet(lake_path("bronze", "weather"))
                 .withColumn("heure", (F.unix_timestamp(F.col("time").cast("timestamp")) / 3600).cast("long")).cache())
        if meteo.count() != meteo.select("airport", "heure").distinct().count():
            log.error("Heures en double dans la météo")
            return 1
        medianes = dict(zip(MESURES, (q[0] for q in meteo.approxQuantile(MESURES, [0.5], 0.001))))

        vols = spark.read.format("delta").load(lake_path("gold", "features_ml"))
        ecriture = {"overwriteSchema": "true"}
        if args.mois:
            debut, fin = bornes_mois(args.mois)
            periode = f"FlightDate >= '{debut}' AND FlightDate <= '{fin}'"
            vols = vols.where(periode)
            ecriture = {"replaceWhere": periode}
        df = ajouter_heure_utc(vols)
        df = joindre(df, meteo, "Origin", "dep_utc", "origin", medianes)
        df = joindre(df, meteo, "Dest", "arr_utc", "dest", medianes).drop("dep_utc", "arr_utc")
        cible = lake_path("gold", "features_ml_meteo")
        df.write.format("delta").mode("overwrite").options(**ecriture).partitionBy("Year").save(cible)

        ecrit = spark.read.format("delta").load(cible)
        if args.mois:
            ecrit = ecrit.where(periode)
        top = [r[0] for r in meteo.select("airport").distinct().collect()]
        nouvelles = [c for c in ecrit.columns if c not in vols.columns]
        b = ecrit.agg(F.count("*").alias("n"),
                      F.avg(F.col("origin_meteo").cast("int")).alias("o"), F.avg(F.col("dest_meteo").cast("int")).alias("d"),
                      F.avg(F.when(F.col("Origin").isin(top), F.col("origin_meteo").cast("int"))).alias("top"),
                      F.sum(F.greatest(*[F.col(c).isNull().cast("int") for c in nouvelles])).alias("nuls")).first()
        avant = vols.count()
    finally:
        spark.stop()
    log.info("%s vols, %d colonnes dont %d de météo, en %.1f min", f"{b['n']:,}", len(ecrit.columns), len(nouvelles),
             (time.time() - t0) / 60)
    log.info("Météo connue : %.1f %% des départs, %.1f %% des arrivées, %.1f %% des départs du top %d",
             b["o"] * 100, b["d"] * 100, b["top"] * 100, len(top))
    if b["n"] != avant or b["nuls"] or b["top"] < 0.8:
        log.error("Contrôle échoué : %s vols avant, %s valeurs vides", f"{avant:,}", b["nuls"])
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
