"""
Étape M — Gradient Boosted Trees (Spark MLlib) avec recherche des réglages.

1. Validation croisée (3 parts) sur un échantillon de ml_train : 18 réglages, 54 entraînements.
2. Entraînement des meilleurs réglages sur tout ml_train.
3. Évaluation sur ml_val (choix du seuil et du modèle final) puis sur ml_test.

Usage :
  python spark_jobs/train_model_gbt.py
  python spark_jobs/train_model_gbt.py --reglages 5 100 0.1   # sans refaire la recherche
"""
import argparse
import logging
import sys
import time

from common import ROOT, build_spark, lake_path
from ml_utils import (
    chemin_modele, configurer_mlflow, enregistrer_importance, evaluer, meilleur_seuil, mlflow,
    noms_features, predire,
)
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.storagelevel import StorageLevel

log = logging.getLogger("train_model_gbt")
REGLAGES = ("maxDepth", "maxIter", "stepSize")


def chercher_reglages(gbt: GBTClassifier, complet, vols_cv: int) -> dict:
    """Validation croisée sur un échantillon ; renvoie les réglages qui donnent la meilleure AUC."""
    grille = (ParamGridBuilder()
              .addGrid(gbt.maxDepth, [5, 8, 10])
              .addGrid(gbt.maxIter, [20, 50, 100])
              .addGrid(gbt.stepSize, [0.05, 0.1]).build())
    t0 = time.time()
    ech = complet.sample(min(1.0, vols_cv / complet.count()), seed=42).repartition(24).cache()
    n_cv = ech.count()
    log.info("Validation croisée : %d réglages x 3 parts sur %s vols", len(grille), f"{n_cv:,}")
    cv = CrossValidator(estimator=gbt, estimatorParamMaps=grille, numFolds=3, parallelism=4, seed=42,
                        evaluator=BinaryClassificationEvaluator(metricName="areaUnderROC")).fit(ech)
    ech.unpersist()
    essais = sorted(({p.name: v for p, v in g.items()} | {"auc": a} for g, a in zip(grille, cv.avgMetrics)),
                    key=lambda e: -e["auc"])
    meilleurs = {k: essais[0][k] for k in REGLAGES}
    duree_cv = time.time() - t0
    mlflow.log_text("maxDepth,maxIter,stepSize,auc\n" + "\n".join(
        f"{e['maxDepth']},{e['maxIter']},{e['stepSize']},{e['auc']:.5f}" for e in essais), "validation_croisee.csv")
    log.info("Réglages testés en %.1f min. Meilleurs : %s (AUC %.4f), moins bons : AUC %.4f",
             duree_cv / 60, meilleurs, essais[0]["auc"], essais[-1]["auc"])
    mlflow.log_params({"vols_cv": n_cv})
    mlflow.log_metric("duree_cv_s", duree_cv)
    return meilleurs


def main() -> int:
    parser = argparse.ArgumentParser(description="GBT avec recherche des réglages")
    parser.add_argument("--vols-cv", type=int, default=300_000, help="vols utilisés pour la validation croisée")
    parser.add_argument("--fraction", type=float, default=1.0, help="part de ml_train pour l'entraînement final")
    parser.add_argument("--reglages", nargs=3, metavar=("maxDepth", "maxIter", "stepSize"),
                        help="réglages déjà connus : saute la validation croisée")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    for bruyant in ("py4j", "alembic", "mlflow"):
        logging.getLogger(bruyant).setLevel(logging.WARNING)

    configurer_mlflow()
    spark = build_spark("train_model_gbt")
    spark.sparkContext.setLogLevel("ERROR")
    # Coupe régulièrement l'historique de calcul, qui s'allonge à chaque arbre
    spark.sparkContext.setCheckpointDir((ROOT / "data" / "_checkpoints").as_uri())
    try:
        complet = spark.read.format("delta").load(lake_path("gold", "ml_train"))
        noms = noms_features(complet)
        complet = complet.select("features", "label", "classWeight")
        gbt = GBTClassifier(weightCol="classWeight", subsamplingRate=0.8, seed=42, cacheNodeIds=True,
                            checkpointInterval=10, maxMemoryInMB=1024)

        with mlflow.start_run(run_name="gbt"):
            # 1. Réglages
            if args.reglages:
                prof, arbres, pas = args.reglages
                meilleurs = dict(zip(REGLAGES, (int(prof), int(arbres), float(pas))))
            else:
                meilleurs = chercher_reglages(gbt, complet, args.vols_cv)

            # 2. Entraînement final
            t0 = time.time()
            train = complet.sample(args.fraction, seed=42) if args.fraction < 1 else complet
            train = train.persist(StorageLevel.MEMORY_AND_DISK)
            n = train.count()
            log.info("Entraînement final sur %s vols", f"{n:,}")
            modele = gbt.copy({getattr(gbt, k): v for k, v in meilleurs.items()}).fit(train)
            duree = time.time() - t0
            train.unpersist()
            if args.fraction == 1:
                modele.write().overwrite().save(chemin_modele("gbt"))

            # 3. Évaluation : le seuil est choisi sur la validation, puis appliqué tel quel au test
            mlflow.log_params(meilleurs | {"vols_train": n, "subsamplingRate": 0.8})
            seuil = None
            for jeu in ("val", "test"):
                pred = predire(modele, spark.read.format("delta").load(lake_path("gold", f"ml_{jeu}")))
                seuil = seuil or meilleur_seuil(pred)
                m = evaluer(pred, seuil)
                pred.unpersist()
                mlflow.log_metrics({f"{jeu}_{k}": v for k, v in m.items()})
                log.info("gbt %s : AUC-ROC %.4f | PR-AUC %.4f | seuil %.2f : précision %.3f, rappel %.3f, F1 %.3f",
                         jeu, m["auc_roc"], m["pr_auc"], seuil, m["precision"], m["recall"], m["f1"])
                log.info("gbt %s : confusion TP %s FP %s FN %s TN %s", jeu, *(f"{m[k]:,}" for k in ("tp", "fp", "fn", "tn")))
            mlflow.log_metric("duree_s", duree)
            top = enregistrer_importance(noms, modele.featureImportances.toArray(), "importance_features.csv")
            log.info("gbt : entraînement final %.1f min, features principales %s", duree / 60,
                     ", ".join(f"{f} ({v:.3f})" for f, v in top[:8]))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
