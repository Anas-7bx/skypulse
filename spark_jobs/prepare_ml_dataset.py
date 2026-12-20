"""
Étape K — Prépare les jeux d'entraînement, de validation et de test.

Découpage chronologique : on apprend sur le passé et on évalue sur le futur.
  train : jusqu'au 2024-08-31 · validation : sept.-oct. 2024 · test : nov.-déc. 2024

Les transformations (encodage, échelle) sont ajustées sur train uniquement, puis
enregistrées dans models/preparation_features pour être réutilisées à la prédiction.

Usage : python spark_jobs/prepare_ml_dataset.py
"""
import logging
import sys
import time

from common import ROOT, build_spark, lake_path
from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import functions as F

PERIODES = {
    "train": ("2023-01-02", "2024-08-31"),
    "val": ("2024-09-01", "2024-10-31"),
    "test": ("2024-11-01", "2024-12-31"),
}

# Origin et Dest (355 valeurs) sont représentés par leurs taux de retard, pas par du one-hot.
# Year est exclu : toute la validation et tout le test sont en 2024.
CATEGORIELLES = ["Reporting_Airline", "TimeOfDay", "DayOfWeek", "Month"]
NUMERIQUES = [
    "dep_minute_of_day", "Distance", "CRSElapsedTime",
    "carrier_delay_rate_30d", "route_delay_rate_30d", "origin_delay_rate_30d", "dest_delay_rate_30d",
    "origin_hourly_load", "origin_delay_rate_3h", "carrier_delay_rate_3h",
    "previous_flight_delay", "tail_cumulative_delay_today", "tail_flights_today", "turnaround_min",
]
BOOLEENNES = ["Weekend", "IsHoliday"]

PREPARATION = ROOT / "models" / "preparation_features"

log = logging.getLogger("prepare_ml_dataset")


def pipeline_preparation() -> Pipeline:
    index = [f"{c}_idx" for c in CATEGORIELLES]
    vecteurs = [f"{c}_vec" for c in CATEGORIELLES]
    return Pipeline(stages=[
        # keep : une compagnie jamais vue à l'entraînement ne fait pas échouer la prédiction
        StringIndexer(inputCols=CATEGORIELLES, outputCols=index, handleInvalid="keep", stringOrderType="alphabetAsc"),
        OneHotEncoder(inputCols=index, outputCols=vecteurs),
        VectorAssembler(inputCols=NUMERIQUES, outputCol="num"),
        StandardScaler(inputCol="num", outputCol="num_std", withMean=True, withStd=True),
        VectorAssembler(inputCols=["num_std", *BOOLEENNES, *vecteurs], outputCol="features"),
    ])


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    t0 = time.time()
    spark = build_spark("prepare_ml_dataset")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        gold = spark.read.format("delta").load(lake_path("gold", "features_ml"))
        parties = {nom: gold.where(F.col("FlightDate").between(*bornes)) for nom, bornes in PERIODES.items()}

        modele = pipeline_preparation().fit(parties["train"])
        modele.write().overwrite().save(PREPARATION.as_uri())

        # Poids inversement proportionnels aux classes : chacune pèse autant à l'entraînement
        taux = parties["train"].agg(F.avg("DepDel15")).first()[0]
        poids = F.when(F.col("DepDel15") == 1, 0.5 / taux).otherwise(0.5 / (1 - taux))

        for nom, df in parties.items():
            cible = lake_path("gold", f"ml_{nom}")
            (modele.transform(df)
             .select("FlightDate", "Reporting_Airline", "Origin", "Dest", "CRSDepTime", "Tail_Number",
                     "features", F.col("DepDel15").cast("double").alias("label"),
                     (poids if nom == "train" else F.lit(1.0)).alias("classWeight"))
             .write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(cible))
            b = (spark.read.format("delta").load(cible)
                 .agg(F.count("*").alias("n"), F.min("FlightDate").alias("a"), F.max("FlightDate").alias("b"),
                      F.avg("label").alias("t"), F.sum("classWeight").alias("w")).first())
            log.info("%s : %s vols, du %s au %s, %.1f %% de retards, somme des poids %s",
                     nom, f"{b['n']:,}", b["a"], b["b"], b["t"] * 100, f"{b['w']:,.0f}")
            if str(b["a"]) < PERIODES[nom][0] or str(b["b"]) > PERIODES[nom][1] or not b["n"]:
                log.error("Période inattendue pour %s", nom)
                return 1
    finally:
        spark.stop()
    log.info("Terminé en %.1f min", (time.time() - t0) / 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
