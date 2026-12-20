"""
Étape L — Modèles de référence : Logistic Regression et Random Forest.

Entraînés sur ml_train, évalués sur ml_val. Le test n'est pas utilisé ici : il sert
une seule fois, pour le modèle final (étape M).

Usage : python spark_jobs/train_model_baseline.py [--fraction 1.0]
"""
import argparse
import logging
import sys
import time

from common import build_spark, lake_path
from ml_utils import (
    chemin_modele, configurer_mlflow, enregistrer_importance, evaluer, meilleur_seuil, mlflow,
    noms_features, predire,
)
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.storagelevel import StorageLevel

log = logging.getLogger("train_model_baseline")


def modeles() -> dict:
    """À appeler après le démarrage de Spark."""
    # standardization=False : les features sont déjà à l'échelle (étape K)
    return {
        "baseline_lr": LogisticRegression(maxIter=100, regParam=0.01, weightCol="classWeight", standardization=False),
        "baseline_rf": RandomForestClassifier(numTrees=50, maxDepth=10, weightCol="classWeight",
                                              featureSubsetStrategy="onethird", subsamplingRate=0.5, seed=42),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Modèles de référence")
    parser.add_argument("--fraction", type=float, default=1.0, help="part de ml_train utilisée (0 à 1)")
    parser.add_argument("--modele", choices=["baseline_lr", "baseline_rf"], help="n'entraîner qu'un modèle")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    for bruyant in ("py4j", "alembic", "mlflow"):
        logging.getLogger(bruyant).setLevel(logging.WARNING)

    configurer_mlflow()
    spark = build_spark("train_model_baseline")
    spark.sparkContext.setLogLevel("ERROR")
    auc = {}
    try:
        train = spark.read.format("delta").load(lake_path("gold", "ml_train"))
        noms = noms_features(train)
        if args.fraction < 1:
            train = train.sample(args.fraction, seed=42)
        train = train.select("features", "label", "classWeight").persist(StorageLevel.MEMORY_AND_DISK)
        val = spark.read.format("delta").load(lake_path("gold", "ml_val"))
        n = train.count()
        log.info("Entraînement sur %s vols, %d features", f"{n:,}", len(noms))

        for nom, algo in modeles().items():
            if args.modele and nom != args.modele:
                continue
            t0 = time.time()
            with mlflow.start_run(run_name=nom):
                modele = algo.fit(train)
                duree = time.time() - t0
                pred = predire(modele, val)
                m = evaluer(pred, meilleur_seuil(pred))
                pred.unpersist()
                auc[nom] = m["auc_roc"]

                mlflow.log_params({p.name: v for p, v in algo.extractParamMap().items() if not p.name.endswith("Col")})
                mlflow.log_params({"fraction_train": args.fraction, "vols_train": n})
                mlflow.log_metrics({f"val_{k}": v for k, v in m.items()} | {"duree_s": duree})
                poids = modele.coefficients if nom == "baseline_lr" else modele.featureImportances.toArray()
                top = enregistrer_importance(noms, poids, "importance_features.csv")
                # Un essai sur une partie des données ne remplace pas le modèle complet
                if args.fraction == 1:
                    modele.write().overwrite().save(chemin_modele(nom))

            log.info("%s : AUC-ROC %.4f | PR-AUC %.4f | seuil %.2f : précision %.3f, rappel %.3f, F1 %.3f | %.1f min",
                     nom, m["auc_roc"], m["pr_auc"], m["seuil"], m["precision"], m["recall"], m["f1"], duree / 60)
            log.info("%s : confusion TP %s FP %s FN %s TN %s", nom, *(f"{m[k]:,}" for k in ("tp", "fp", "fn", "tn")))
            log.info("%s : features principales %s", nom, ", ".join(f"{f} ({v:.3f})" for f, v in top[:8]))
    finally:
        spark.stop()

    faibles = [nom for nom, a in auc.items() if a <= 0.70]
    if faibles:
        log.warning("AUC-ROC <= 0.70 : %s", faibles)
    return 0


if __name__ == "__main__":
    sys.exit(main())
