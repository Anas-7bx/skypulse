"""
Fin de l'étape M — Enregistre le modèle retenu dans le registre MLflow.

Nom : vols_delay_predictor, alias « staging » (les « stages » de MLflow 2 sont remplacés
par des alias dans MLflow 3). Chargement : models:/vols_delay_predictor@staging

Enregistre aussi, avec le modèle :
  - infos.json : features, catégories et seuil de décision ;
  - reference.json : la distribution de chaque feature sur l'entraînement, pour détecter
    plus tard une dérive des données (étape N).

Usage : python spark_jobs/register_model.py [--modele xgboost_meteo]
"""
import argparse
import json
import logging
import sys

import xgboost as xgb
from common import ROOT, build_spark, lake_path
from ml_utils import EXPERIENCE, configurer_mlflow, mlflow
from prepare_ml_dataset import PERIODES
from pyspark.sql import functions as F

NOM_REGISTRE = "vols_delay_predictor"
ALIAS = "staging"
QUANTILES = [i / 10 for i in range(1, 10)]

log = logging.getLogger("register_model")


def reference(table: str, features: list[str]) -> dict:
    """
    Distribution de chaque feature sur l'entraînement : part des vols par tranche (bornes =
    déciles) pour les numériques, part de chaque valeur pour les catégories.
    """
    spark = build_spark("register_model")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        train = spark.read.format("delta").load(lake_path("gold", table)).where(
            F.col("FlightDate").between(*PERIODES["train"]))
        numeriques = [c for c, t in train.dtypes if c in features and t in ("int", "double", "float", "boolean")]
        train = train.withColumns({c: F.col(c).cast("double") for c in numeriques}).cache()
        n = train.count()
        ref = {}
        for c, q in zip(numeriques, train.approxQuantile(numeriques, QUANTILES, 0.001)):
            bornes = sorted(set(q))
            # Tranche i = nombre de bornes <= valeur (même règle que np.searchsorted(..., "right"))
            tranche = sum((F.col(c) >= b).cast("int") for b in bornes)
            comptes = dict(train.groupBy(tranche.alias("t")).count().collect())
            ref[c] = {"bornes": bornes, "parts": [comptes.get(i, 0) / n for i in range(len(bornes) + 1)]}
        for c in [f for f in features if f not in numeriques]:
            ref[c] = {"parts": {str(r[0]): r[1] / n for r in train.groupBy(c).count().collect()}}
    finally:
        spark.stop()
    return ref


def main() -> int:
    parser = argparse.ArgumentParser(description="Enregistre le modèle final dans MLflow")
    parser.add_argument("--modele", default="xgboost_meteo", choices=["xgboost", "xgboost_meteo"])
    parser.add_argument("--si-meilleur", action="store_true",
                        help="ne remplacer le modèle en service que si l'AUC de validation est meilleure "
                             "(réentraînement automatique du DAG retrain_weekly)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    for bruyant in ("py4j", "alembic", "mlflow"):
        logging.getLogger(bruyant).setLevel(logging.WARNING)

    dossier = ROOT / "models" / args.modele
    infos = json.loads((dossier / "infos.json").read_text(encoding="utf-8"))

    configurer_mlflow()
    client = mlflow.MlflowClient()
    exp = client.get_experiment_by_name(EXPERIENCE)
    runs = client.search_runs([exp.experiment_id], f"attributes.run_name = '{args.modele}' and "
                              "attributes.status = 'FINISHED'", order_by=["attributes.start_time DESC"])
    runs = [r for r in runs if int(r.data.params.get("vols_train", 0)) > 11_000_000]
    if not runs:
        log.error("Aucun entraînement complet nommé %s dans MLflow", args.modele)
        return 1
    run = runs[0]

    if args.si_meilleur:
        try:
            en_service = client.get_model_version_by_alias(NOM_REGISTRE, ALIAS)
        except mlflow.exceptions.MlflowException:
            en_service = None
        if en_service:
            ancien = client.get_run(en_service.run_id).data.metrics["val_auc_roc"]
            nouveau = run.data.metrics["val_auc_roc"]
            if en_service.run_id == run.info.run_id or nouveau <= ancien:
                log.info("Modèle en service conservé : version %s, AUC validation %.4f ; nouvel entraînement %.4f",
                         en_service.version, ancien, nouveau)
                return 0
            log.info("Nouvel entraînement meilleur (AUC validation %.4f > %.4f) : il remplace la version %s",
                     nouveau, ancien, en_service.version)

    table = "features_ml_meteo" if args.modele == "xgboost_meteo" else "features_ml"
    ref = reference(table, infos["features"])
    (dossier / "reference.json").write_text(json.dumps(ref, indent=1), encoding="utf-8")

    booster = xgb.Booster(model_file=str(dossier / "modele.json"))
    with mlflow.start_run(run_id=run.info.run_id):
        mlflow.log_artifact(str(dossier / "infos.json"), "model_infos")
        mlflow.log_artifact(str(dossier / "reference.json"), "model_infos")
        info = mlflow.xgboost.log_model(booster, name="model", model_format="json",
                                        registered_model_name=NOM_REGISTRE)
    version = info.registered_model_version
    client.set_registered_model_alias(NOM_REGISTRE, ALIAS, version)
    client.set_model_version_tag(NOM_REGISTRE, version, "stage", ALIAS)
    client.update_model_version(NOM_REGISTRE, version, description=(
        f"{args.modele} — AUC validation {run.data.metrics['val_auc_roc']:.4f}, "
        f"AUC test {run.data.metrics['test_auc_roc']:.4f}, seuil {infos['seuil']}"))
    log.info("%s version %s (run %s) enregistré avec l'alias « %s »", NOM_REGISTRE, version, run.info.run_id, ALIAS)

    # Vérification : le modèle chargé depuis le registre donne les mêmes prédictions
    charge = mlflow.xgboost.load_model(f"models:/{NOM_REGISTRE}@{ALIAS}")
    if charge.save_raw("json") != booster.save_raw("json"):
        log.error("Le modèle relu depuis le registre est différent")
        return 1
    log.info("Relecture depuis models:/%s@%s : identique", NOM_REGISTRE, ALIAS)
    return 0


if __name__ == "__main__":
    sys.exit(main())
