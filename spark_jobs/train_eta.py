"""
Prototype ETA : entraîne un XGBoost qui prédit les minutes restantes avant l'atterrissage d'un avion en approche.

Données : relevés OpenSky Silver (silver/opensky_states). Exemples = positions en approche (voir eta_commun.py)
suivies d'un atterrissage observé moins de 2 h plus tard, sans interruption du flux (trou > 10 min) entre les deux.
Découpage dans le temps, par heure d'atterrissage : 70 % des atterrissages les plus anciens pour l'entraînement
(dont les 15 derniers % pour l'arrêt anticipé), 30 % les plus récents pour le test.

Comparaison avec l'ETA « naïf » distance / vitesse sol, sur les mêmes positions de test.
Suivi : MLflow, expérience « skypulse_eta ». Modèle : models/eta_arrivee/ (modele.json + infos.json).

Prototype : avec quelques heures de flux, les chiffres sont indicatifs ; relancer après une semaine de collecte.
Usage : python spark_jobs/train_eta.py
"""
import json
import logging
import os
import sys
import time

import numpy as np
import pandas as pd
import xgboost as xgb
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import ROOT, build_spark, lake_path
from eta_commun import CATEGORIELLES, FEATURES, aeroports, atterrissages, features_approche, positions_compagnies

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("train_eta")
os.environ.setdefault("MLFLOW_DISABLE_TELEMETRY", "true")
import mlflow  # noqa: E402

EXPERIENCE = "skypulse_eta"
TROU_MAX_S = 600
HORIZON_MAX_MIN = 120


def exemples(spark):
    aeros = aeroports(spark)
    w = Window.partitionBy("icao24").orderBy("snapshot_time")
    ecart = F.col("snapshot_time").cast("long") - F.lag("snapshot_time").over(w).cast("long")
    # Segment = suite de relevés sans trou de plus de 10 min (veille du Mac, perte de couverture...)
    pos = (positions_compagnies(spark)
           .withColumn("nouveau", F.when(ecart.isNull() | (ecart > TROU_MAX_S), 1).otherwise(0))
           .withColumn("seg", F.sum("nouveau").over(w.rowsBetween(Window.unboundedPreceding, 0)))
           .cache())
    feats = features_approche(pos, aeros)
    poses = (atterrissages(pos, aeros)
             .join(pos.select("icao24", F.col("snapshot_time").alias("t_sol"), F.col("seg").alias("seg_sol")), ["icao24", "t_sol"])
             .select("icao24", "t_atterrissage", "aeroport_reel", "seg_sol"))
    paires = (feats.join(poses, "icao24")
              .where((F.col("t_atterrissage") > F.col("snapshot_time")) & (F.col("seg") == F.col("seg_sol")))
              .withColumn("minutes_restantes", (F.col("t_atterrissage").cast("long") - F.col("snapshot_time").cast("long")) / 60)
              .where((F.col("minutes_restantes") > 0) & (F.col("minutes_restantes") <= HORIZON_MAX_MIN)))
    # Premier atterrissage après la position
    premier = F.row_number().over(Window.partitionBy("icao24", "snapshot_time").orderBy("t_atterrissage"))
    return (paires.withColumn("r", premier).where("r = 1")
            .withColumn("destination_juste", F.col("aeroport") == F.col("aeroport_reel"))
            .select("icao24", "callsign", "snapshot_time", "t_atterrissage", "aeroport_reel", "destination_juste",
                    "minutes_restantes", *FEATURES))


def erreurs(y, p) -> dict:
    e = np.abs(np.asarray(y) - np.asarray(p))
    return {"mae_min": float(e.mean()), "mediane_min": float(np.median(e)), "a_3min_pct": float((e <= 3).mean() * 100),
            "a_5min_pct": float((e <= 5).mean() * 100)}


def main() -> int:
    t0 = time.time()
    spark = build_spark("train_eta")
    df = exemples(spark).toPandas()
    spark.stop()
    if df.empty or df["t_atterrissage"].nunique() < 50:
        log.error("Pas assez d'atterrissages observés (%d) : laisser tourner le flux OpenSky plus longtemps",
                  df["t_atterrissage"].nunique() if not df.empty else 0)
        return 1
    vols = df.groupby(["icao24", "t_atterrissage"]).ngroups
    log.info("%d positions en approche, %d atterrissages observés, du %s au %s", len(df), vols,
             df["snapshot_time"].min(), df["snapshot_time"].max())

    # Découpage temporel par atterrissage
    instants = np.sort(df["t_atterrissage"].unique())
    c_test = instants[int(len(instants) * 0.70)]
    c_val = instants[int(len(instants) * 0.70 * 0.85)]
    jeux = {"train": df[df["t_atterrissage"] < c_val], "val": df[(df["t_atterrissage"] >= c_val) & (df["t_atterrissage"] < c_test)],
            "test": df[df["t_atterrissage"] >= c_test]}
    for nom, j in jeux.items():
        log.info("%-5s : %6d positions, %4d atterrissages, destination devinée juste pour %.1f %%", nom, len(j),
                 j.groupby(["icao24", "t_atterrissage"]).ngroups, j["destination_juste"].mean() * 100)

    categories = sorted(df["aeroport"].unique())

    def matrice(j):
        x = j[FEATURES].copy()
        x["aeroport"] = pd.Categorical(x["aeroport"], categories=categories)
        return xgb.DMatrix(x, label=j["minutes_restantes"], enable_categorical=True)

    # Le modèle apprend sur les positions dont la destination devinée est la bonne (sinon la réponse est fausse)
    propres = {k: v[v["destination_juste"]] for k, v in jeux.items()}
    params = {"objective": "reg:absoluteerror", "max_depth": 6, "learning_rate": 0.05, "subsample": 0.8,
              "colsample_bytree": 0.9, "min_child_weight": 5, "tree_method": "hist", "seed": 42}
    modele = xgb.train(params, matrice(propres["train"]), 2000, evals=[(matrice(propres["val"]), "val")],
                       early_stopping_rounds=50, verbose_eval=False)
    arbres = modele.best_iteration + 1
    modele = modele[:arbres]

    test = propres["test"]
    p_test = modele.predict(matrice(test))
    m_modele, m_naif = erreurs(test["minutes_restantes"], p_test), erreurs(test["minutes_restantes"], test["eta_naif_min"])
    dest_test = jeux["test"]
    dest_vols = dest_test.sort_values("snapshot_time").groupby(["icao24", "t_atterrissage"]).last()["destination_juste"].mean()
    log.info("Destination devinée (test) : %.1f %% des positions, %.1f %% des vols au dernier relevé avant l'atterrissage",
             dest_test["destination_juste"].mean() * 100, dest_vols * 100)
    log.info("ETA test (%d positions) : XGBoost MAE %.2f min (%.0f %% à ±3 min) | naïf distance/vitesse MAE %.2f min (%.0f %% à ±3 min)",
             len(test), m_modele["mae_min"], m_modele["a_3min_pct"], m_naif["mae_min"], m_naif["a_3min_pct"])

    gain = modele.get_score(importance_type="total_gain")
    total = sum(gain.values()) or 1
    importance = sorted(((f, gain.get(f, 0) / total) for f in FEATURES), key=lambda t: -t[1])

    mlflow.set_tracking_uri(f"sqlite:///{(ROOT / 'mlflow' / 'mlflow.db').as_posix()}")
    if mlflow.get_experiment_by_name(EXPERIENCE) is None:
        mlflow.create_experiment(EXPERIENCE, artifact_location=(ROOT / "mlflow" / "artifacts").as_uri())
    mlflow.set_experiment(EXPERIENCE)
    infos = {
        "features": FEATURES, "categorielles": CATEGORIELLES, "categories": {"aeroport": categories},
        "arbres": arbres, "params": params,
        "donnees": {"debut": str(df["snapshot_time"].min()), "fin": str(df["snapshot_time"].max()),
                    "positions": len(df), "atterrissages": vols},
        "test": {"positions": len(test), "modele": m_modele, "naif": m_naif,
                 "destination_juste_pct": float(dest_test["destination_juste"].mean() * 100),
                 "destination_juste_vols_pct": float(dest_vols * 100)},
        "importance": importance, "entraine_le": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    with mlflow.start_run(run_name="xgboost_eta"):
        mlflow.log_params(params | {"arbres": arbres, "atterrissages": vols, "positions": len(df)})
        mlflow.log_metrics({f"test_{k}": v for k, v in m_modele.items()} | {f"naif_{k}": v for k, v in m_naif.items()}
                           | {"destination_juste_pct": infos["test"]["destination_juste_pct"], "duree_s": time.time() - t0})
        mlflow.log_text("feature,valeur\n" + "\n".join(f"{f},{v:.6f}" for f, v in importance), "importance_features.csv")
        mlflow.log_text(json.dumps(infos, indent=1, default=str), "infos.json")
    sortie = ROOT / "models" / "eta_arrivee"
    sortie.mkdir(parents=True, exist_ok=True)
    modele.save_model(sortie / "modele.json")
    (sortie / "infos.json").write_text(json.dumps(infos, indent=1, default=str), encoding="utf-8")
    log.info("Modèle enregistré : %s (%d arbres), %.1f min", sortie, arbres, (time.time() - t0) / 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
