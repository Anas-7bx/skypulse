"""
Prototype ETA : prédiction en continu de l'heure d'atterrissage des avions en approche.

Toutes les --intervalle secondes : lit le dernier relevé OpenSky de silver/opensky_states, garde les avions
en approche (eta_commun.py), devine leur destination, prédit les minutes restantes avec models/eta_arrivee/,
puis :
  - remplace la table Postgres gold.eta_live (lue par le portail, page « Arrivées ») ;
  - ajoute les prédictions à la table Delta gold/eta_predictions (pour comparer plus tard au réel).
Un relevé déjà traité n'est pas recalculé.

Usage :
  python spark_jobs/predict_eta_live.py              # en continu, toutes les 60 s
  python spark_jobs/predict_eta_live.py --une-fois   # un seul passage (test)
"""
import argparse
import json
import logging
import os
import sys
import time

import pandas as pd
import xgboost as xgb
from pyspark.sql import functions as F

from common import ROOT, build_spark, lake_path
from eta_commun import FEATURES, aeroports, features_approche, positions_compagnies

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("predict_eta_live")
POSTGRES_JDBC = "org.postgresql:postgresql:42.7.8"
DOSSIER = ROOT / "models" / "eta_arrivee"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--intervalle", type=int, default=60)
    parser.add_argument("--une-fois", action="store_true")
    args = parser.parse_args()
    if not (DOSSIER / "modele.json").exists():
        log.error("Modèle absent : lancer d'abord python spark_jobs/train_eta.py")
        return 1
    mot_de_passe = os.getenv("GOLD_ECRITURE_PASSWORD")
    if not mot_de_passe:
        log.error("GOLD_ECRITURE_PASSWORD manquant dans .env")
        return 1
    jdbc = {"url": os.getenv("GOLD_JDBC_URL", "jdbc:postgresql://127.0.0.1:5433/gold"),
            "user": os.getenv("GOLD_ECRITURE_USER", "gold_ecriture"), "password": mot_de_passe,
            "driver": "org.postgresql.Driver"}

    modele = xgb.Booster()
    modele.load_model(DOSSIER / "modele.json")
    infos = json.loads((DOSSIER / "infos.json").read_text(encoding="utf-8"))
    categories = infos["categories"]["aeroport"]

    os.environ["SPARK_DRIVER_MEMORY"] = os.getenv("ETA_DRIVER_MEMORY", "2g")
    spark = build_spark("predict_eta_live", packages=[POSTGRES_JDBC])
    spark.sparkContext.setLogLevel("ERROR")
    aeros = aeroports(spark).cache()
    dernier_traite = None
    log.info("Prédiction ETA en continu (modèle entraîné le %s sur %s atterrissages), toutes les %d s",
             infos["entraine_le"], infos["donnees"]["atterrissages"], args.intervalle)
    try:
        while True:
            debut = time.time()
            pos = positions_compagnies(spark).where(F.col("snapshot_date") >= F.date_sub(F.current_date(), 1))
            dernier = pos.agg(F.max("snapshot_time")).first()[0]
            if dernier is None:
                log.warning("Aucun relevé OpenSky récent dans silver/opensky_states")
            elif dernier == dernier_traite:
                log.info("Relevé %s déjà traité, en attente du suivant", dernier)
            else:
                releve = pos.where(F.col("snapshot_time") == F.lit(dernier))
                feats = features_approche(releve, aeros).toPandas()
                n_avions = releve.select("icao24").distinct().count()
                if feats.empty:
                    log.info("Relevé %s : aucun avion en approche", dernier)
                else:
                    x = feats[FEATURES].copy()
                    # Un aéroport absent de l'entraînement devient « inconnu » (NaN) : XGBoost le gère
                    x["aeroport"] = pd.Categorical(x["aeroport"], categories=categories)
                    feats["eta_min"] = modele.predict(xgb.DMatrix(x, enable_categorical=True)).clip(min=0)
                    feats["heure_atterrissage_prevue"] = feats["snapshot_time"] + pd.to_timedelta(feats["eta_min"], unit="m")
                    feats["predit_a"] = pd.Timestamp.now(tz="UTC").tz_localize(None)
                    sortie = feats[["snapshot_time", "icao24", "callsign", "Reporting_Airline", "aeroport", "dist_km",
                                    "ecart_cap", "altitude_m", "vitesse_kmh", "vitesse_verticale_ms", "eta_naif_min",
                                    "eta_min", "heure_atterrissage_prevue", "predit_a"]].rename(
                        columns={"Reporting_Airline": "compagnie"})
                    sdf = spark.createDataFrame(sortie)
                    (sdf.write.format("jdbc").options(**jdbc, dbtable="public.eta_live").option("truncate", "true")
                        .mode("overwrite").save())
                    (sdf.withColumn("prediction_date", F.to_date("snapshot_time")).write.format("delta").mode("append")
                        .partitionBy("prediction_date").save(lake_path("gold", "eta_predictions")))
                    log.info("Relevé %s : %d avions, %d en approche vers %d aéroports, ETA médian %.1f min (%.1f s)",
                             dernier, n_avions, len(sortie), sortie["aeroport"].nunique(), sortie["eta_min"].median(),
                             time.time() - debut)
                dernier_traite = dernier
            if args.une_fois:
                return 0
            time.sleep(max(5, args.intervalle - (time.time() - debut)))
    except KeyboardInterrupt:
        log.info("Arrêt demandé")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
