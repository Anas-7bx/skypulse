"""
Prototype ETA : mesure de la précision en conditions réelles.

Chaque prédiction de gold/eta_predictions (écrite par predict_eta_live.py) est comparée à l'atterrissage
réellement observé ensuite dans OpenSky (eta_commun.atterrissages) :
  - destination juste : l'avion s'est posé à l'aéroport deviné ;
  - erreur : |minutes prédites - minutes réelles|, pour le modèle et pour l'estimation distance / vitesse.
Une prédiction reste « en attente » tant que l'atterrissage peut encore arriver (ETA + 30 min), puis devient
« non observé » si l'avion n'a pas été vu se poser (sortie de couverture, interruption du flux...).

Sorties :
  - gold/eta_evaluation (Delta) : une ligne par prédiction évaluée ;
  - Postgres eta_evaluation_heure : bilan par heure (lu par le portail, page « Arrivées »).

Usage : python spark_jobs/evaluer_eta.py [--heures 48]   (aussi appelé toutes les 10 min par predict_eta_live.py)
"""
import argparse
import logging
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import build_spark, lake_path
from eta_commun import aeroports, atterrissages, positions_compagnies

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("evaluer_eta")
POSTGRES_JDBC = "org.postgresql:postgresql:42.7.8"
MARGE_MIN = 30          # délai d'attente après l'ETA prédit avant de déclarer l'atterrissage « non observé »
HORIZON_MAX_MIN = 180


def jdbc_ecriture() -> dict:
    return {"url": os.getenv("GOLD_JDBC_URL", "jdbc:postgresql://127.0.0.1:5433/gold"),
            "user": os.getenv("GOLD_ECRITURE_USER", "gold_ecriture"),
            "password": os.environ["GOLD_ECRITURE_PASSWORD"], "driver": "org.postgresql.Driver"}


def evaluer(spark: SparkSession, heures: int = 48, aeros=None) -> dict | None:
    """Évalue les prédictions des dernières `heures` heures ; renvoie le bilan global (ou None si rien à évaluer)."""
    from delta.tables import DeltaTable
    chemin = lake_path("gold", "eta_predictions")
    if not DeltaTable.isDeltaTable(spark, chemin):
        log.info("gold/eta_predictions absente : rien à évaluer")
        return None
    depuis = F.expr(f"current_timestamp() - INTERVAL {heures} HOURS")
    preds = (spark.read.format("delta").load(chemin)
             .where(F.col("prediction_date") >= F.date_sub(F.current_date(), heures // 24 + 1))
             .where(F.col("snapshot_time") >= depuis))
    aeros = aeros if aeros is not None else aeroports(spark)
    pos = positions_compagnies(spark).where(F.col("snapshot_date") >= F.date_sub(F.current_date(), heures // 24 + 1))
    poses = atterrissages(pos, aeros).select("icao24", "t_atterrissage", "aeroport_reel")
    maintenant = F.current_timestamp()

    # Premier atterrissage observé après chaque prédiction (dans les 3 h)
    paires = (preds.join(poses, "icao24", "left")
              .where(F.col("t_atterrissage").isNull()
                     | ((F.col("t_atterrissage") > F.col("snapshot_time"))
                        & (F.col("t_atterrissage").cast("long") - F.col("snapshot_time").cast("long") <= HORIZON_MAX_MIN * 60))))
    premier = F.row_number().over(Window.partitionBy("icao24", "snapshot_time").orderBy(F.col("t_atterrissage").asc_nulls_last()))
    ev = (paires.withColumn("r", premier).where("r = 1").drop("r")
          .withColumn("reel_min", (F.col("t_atterrissage").cast("long") - F.col("snapshot_time").cast("long")) / 60)
          .withColumn("echeance", F.col("snapshot_time") + F.expr(f"make_interval(0, 0, 0, 0, 0, 0, eta_min * 60 + {MARGE_MIN * 60})"))
          .withColumn("statut", F.when(F.col("t_atterrissage").isNotNull(), F.lit("observe"))
                      .when(F.col("echeance") < maintenant, F.lit("non_observe")).otherwise(F.lit("en_attente")))
          .withColumn("destination_juste", F.col("aeroport") == F.col("aeroport_reel"))
          .withColumn("erreur_min", F.abs(F.col("eta_min") - F.col("reel_min")))
          .withColumn("erreur_naif_min", F.abs(F.col("eta_naif_min") - F.col("reel_min")))
          .select("prediction_date", "snapshot_time", "icao24", "callsign", "compagnie", "aeroport", "aeroport_reel",
                  "statut", "destination_juste", "eta_min", "eta_naif_min", "reel_min", "erreur_min", "erreur_naif_min",
                  "dist_km", "altitude_m")
          .cache())
    if ev.isEmpty():
        log.info("Aucune prédiction sur les %d dernières heures", heures)
        return None
    (ev.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .partitionBy("prediction_date").save(lake_path("gold", "eta_evaluation")))

    # Bilan par heure : l'erreur n'est mesurée que si l'avion s'est posé à l'aéroport deviné
    juste = F.col("statut") == "observe"
    ok = juste & F.col("destination_juste")
    par_heure = (ev.groupBy(F.date_trunc("hour", "snapshot_time").alias("heure"))
                 .agg(F.count("*").alias("predictions"),
                      F.sum(juste.cast("int")).alias("observees"),
                      F.sum((F.col("statut") == "non_observe").cast("int")).alias("non_observees"),
                      F.sum((F.col("statut") == "en_attente").cast("int")).alias("en_attente"),
                      F.sum(ok.cast("int")).alias("destination_juste"),
                      F.avg(F.when(ok, F.col("erreur_min"))).alias("mae_min"),
                      F.avg(F.when(ok, F.col("erreur_naif_min"))).alias("mae_naif_min"),
                      F.avg(F.when(ok, (F.col("erreur_min") <= 3).cast("double"))).alias("part_3min"),
                      F.avg(F.when(ok, (F.col("erreur_naif_min") <= 3).cast("double"))).alias("part_3min_naif"))
                 .orderBy("heure"))
    (par_heure.write.format("jdbc").options(**jdbc_ecriture(), dbtable="public.eta_evaluation_heure")
        .option("truncate", "true").mode("overwrite").save())
    g = ev.agg(F.sum(juste.cast("int")).alias("observees"), F.sum(ok.cast("int")).alias("justes"),
               F.avg(F.when(ok, F.col("erreur_min"))).alias("mae"),
               F.avg(F.when(ok, F.col("erreur_naif_min"))).alias("mae_naif")).first()
    bilan = {"observees": g["observees"] or 0, "destination_juste": g["justes"] or 0, "mae_min": g["mae"],
             "mae_naif_min": g["mae_naif"]}
    log.info("Évaluation réelle : %d prédictions suivies d'un atterrissage, destination juste %d, MAE %s min (naïf %s)",
             bilan["observees"], bilan["destination_juste"],
             f"{bilan['mae_min']:.2f}" if bilan["mae_min"] is not None else "—",
             f"{bilan['mae_naif_min']:.2f}" if bilan["mae_naif_min"] is not None else "—")
    ev.unpersist()
    return bilan


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--heures", type=int, default=48)
    args = parser.parse_args()
    if not os.getenv("GOLD_ECRITURE_PASSWORD"):
        log.error("GOLD_ECRITURE_PASSWORD manquant dans .env")
        return 1
    spark = build_spark("evaluer_eta", packages=[POSTGRES_JDBC])
    spark.sparkContext.setLogLevel("ERROR")
    try:
        evaluer(spark, args.heures)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
