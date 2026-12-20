"""
Bonus étape M — XGBoost sur GPU, comparé aux modèles Spark MLlib.

Mêmes features, périodes, poids et métriques que les autres modèles. Les données sont
lues dans features_ml ; XGBoost gère lui-même les catégories (pas de one-hot).
Les réglages et le nombre d'arbres sont choisis sur la validation, jamais sur le test.

Usage : python spark_jobs/train_model_xgboost.py [--meteo] [--device cuda|cpu] [--fraction 1.0]
"""
import argparse
import itertools
import json
import logging
import sys
import tempfile
import time
from pathlib import Path

import numpy as np
import pandas as pd
import xgboost as xgb
from common import ROOT, build_spark, lake_path
from ml_utils import configurer_mlflow, enregistrer_importance, mlflow
from prepare_ml_dataset import BOOLEENNES, CATEGORIELLES, NUMERIQUES, PERIODES
from pyspark.sql import functions as F
from sklearn.metrics import auc, precision_recall_curve, roc_auc_score

log = logging.getLogger("train_model_xgboost")
METEO_NUM = [f"{p}_{m}" for p in ("origin", "dest") for m in
             ("wind_speed_10m", "wind_gusts_10m", "precipitation", "visibility", "temperature_2m")]


def charger(dossier: str, table: str, numeriques: list[str], categorielles: list[str]) -> dict[str, pd.DataFrame]:
    """Exporte les colonnes utiles avec Spark, puis les charge en pandas, par période."""
    spark = build_spark("train_model_xgboost")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        gold = spark.read.format("delta").load(lake_path("gold", table))
        for nom, bornes in PERIODES.items():
            (gold.where(F.col("FlightDate").between(*bornes))
             .select(*[F.col(c).cast("float") for c in numeriques], *categorielles, "DepDel15")
             .write.parquet(Path(dossier, nom).as_uri()))
    finally:
        spark.stop()
    jeux = {nom: pd.read_parquet(Path(dossier, nom)) for nom in PERIODES}
    for c in categorielles:
        # Mêmes codes de catégories dans les trois jeux, fixés par l'entraînement
        valeurs = sorted(jeux["train"][c].unique())
        for nom in jeux:
            jeux[nom][c] = pd.Categorical(jeux[nom][c], categories=valeurs)
    return jeux


def evaluer(y: np.ndarray, p: np.ndarray, seuil: float) -> dict[str, float]:
    prec, rapp, _ = precision_recall_curve(y, p)
    pred = p >= seuil
    tp, fp = int((pred & (y == 1)).sum()), int((pred & (y == 0)).sum())
    fn = int(y.sum()) - tp
    return {"auc_roc": roc_auc_score(y, p), "pr_auc": auc(rapp, prec), "seuil": seuil,
            "tp": tp, "fp": fp, "fn": fn, "tn": len(y) - tp - fp - fn,
            "precision": tp / (tp + fp) if tp + fp else 0.0, "recall": tp / y.sum(), "f1": 2 * tp / (2 * tp + fp + fn)}


def meilleur_seuil(y: np.ndarray, p: np.ndarray) -> float:
    def f1(s: float) -> float:
        pred = p >= s
        return 2 * (pred & (y == 1)).sum() / (pred.sum() + y.sum())
    return max((round(0.05 + 0.01 * i, 2) for i in range(90)), key=f1)


def main() -> int:
    parser = argparse.ArgumentParser(description="XGBoost")
    parser.add_argument("--meteo", action="store_true", help="utiliser features_ml_meteo (étape J)")
    parser.add_argument("--device", default="cuda", choices=["cuda", "cpu"])
    parser.add_argument("--fraction", type=float, default=1.0, help="part de l'entraînement utilisée")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    for bruyant in ("py4j", "alembic", "mlflow"):
        logging.getLogger(bruyant).setLevel(logging.WARNING)

    numeriques, categorielles = [*NUMERIQUES, *BOOLEENNES], list(CATEGORIELLES)
    if args.meteo:
        numeriques += [*METEO_NUM, "origin_meteo", "dest_meteo"]
        categorielles += ["origin_weather", "dest_weather"]
    features = [*numeriques, *categorielles]
    table, nom_modele = ("features_ml_meteo", "xgboost_meteo") if args.meteo else ("features_ml", "xgboost")

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        jeux = charger(tmp, table, numeriques, categorielles)
    if args.fraction < 1:
        jeux["train"] = jeux["train"].sample(frac=args.fraction, random_state=42)
    y = {nom: df.pop("DepDel15").to_numpy() for nom, df in jeux.items()}
    n, taux = len(y["train"]), y["train"].mean()
    poids = np.where(y["train"] == 1, 0.5 / taux, 0.5 / (1 - taux))
    dtrain = xgb.QuantileDMatrix(jeux["train"][features], y["train"], weight=poids, enable_categorical=True)
    d = {nom: xgb.QuantileDMatrix(jeux[nom][features], y[nom], ref=dtrain, enable_categorical=True)
         for nom in ("val", "test")}
    log.info("Entraînement sur %s vols, %d features, sur %s", f"{n:,}", len(features), args.device)

    configurer_mlflow()
    with mlflow.start_run(run_name=nom_modele):
        t0 = time.time()
        essais = []
        for prof, poids_min in itertools.product((6, 8, 10), (1, 100)):
            params = {"max_depth": prof, "min_child_weight": poids_min, "learning_rate": 0.1, "subsample": 0.8,
                      "colsample_bytree": 0.8, "objective": "binary:logistic", "eval_metric": "auc",
                      "tree_method": "hist", "device": args.device, "seed": 42}
            m = xgb.train(params, dtrain, 2000, evals=[(d["val"], "val")], early_stopping_rounds=50, verbose_eval=False)
            essais.append((m.best_score, m.best_iteration + 1, params, m))
            log.info("max_depth %d, min_child_weight %d : AUC val %.4f avec %d arbres (%.1f min écoulées)",
                     prof, poids_min, m.best_score, m.best_iteration + 1, (time.time() - t0) / 60)
        _, arbres, params, modele = max(essais, key=lambda e: e[0])
        modele = modele[:arbres]
        duree = time.time() - t0

        mlflow.log_params(params | {"arbres": arbres, "vols_train": n})
        mlflow.log_text(json.dumps([{"auc_val": a, "arbres": k} | p for a, k, p, _ in essais], indent=1), "essais.json")
        seuil = None
        for jeu in ("val", "test"):
            p = modele.predict(d[jeu])
            seuil = seuil or meilleur_seuil(y[jeu], p)
            m = evaluer(y[jeu], p, seuil)
            mlflow.log_metrics({f"{jeu}_{k}": v for k, v in m.items()})
            log.info(nom_modele + " %s : AUC-ROC %.4f | PR-AUC %.4f | seuil %.2f : précision %.3f, rappel %.3f, F1 %.3f",
                     jeu, m["auc_roc"], m["pr_auc"], seuil, m["precision"], m["recall"], m["f1"])
            log.info(nom_modele + " %s : confusion TP %s FP %s FN %s TN %s", jeu, *(f"{m[k]:,}" for k in ("tp", "fp", "fn", "tn")))
        mlflow.log_metric("duree_s", duree)
        gain = modele.get_score(importance_type="total_gain")
        total = sum(gain.values())
        top = enregistrer_importance(features, [gain.get(f, 0) / total for f in features], "importance_features.csv")
        log.info(nom_modele + " : %d arbres, 6 essais en %.1f min, features principales %s", arbres, duree / 60,
                 ", ".join(f"{f} ({v:.3f})" for f, v in top[:8]))
        if args.fraction == 1:
            sortie = ROOT / "models" / nom_modele
            sortie.mkdir(parents=True, exist_ok=True)
            modele.save_model(sortie / "modele.json")
            (sortie / "infos.json").write_text(json.dumps(
                {"features": features, "seuil": seuil, "params": params,
                 "categories": {c: [v if isinstance(v, str) else int(v) for v in jeux["train"][c].cat.categories]
                                for c in categorielles}}, indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
