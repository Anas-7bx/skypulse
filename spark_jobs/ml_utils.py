"""Évaluation et suivi MLflow, communs aux scripts d'entraînement."""
import os
from pathlib import Path

from common import ROOT
from prepare_ml_dataset import NUMERIQUES

# MLflow 3 : base SQLite locale, visible avec
#   mlflow ui --backend-store-uri sqlite:///mlflow/mlflow.db
DOSSIER_MLFLOW = ROOT / "mlflow"
EXPERIENCE = "skypulse_depdel15"
os.environ.setdefault("MLFLOW_DISABLE_TELEMETRY", "true")

import mlflow  # noqa: E402
from pyspark.ml.evaluation import BinaryClassificationEvaluator  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def configurer_mlflow() -> None:
    DOSSIER_MLFLOW.mkdir(exist_ok=True)
    mlflow.set_tracking_uri(f"sqlite:///{(DOSSIER_MLFLOW / 'mlflow.db').as_posix()}")
    if mlflow.get_experiment_by_name(EXPERIENCE) is None:
        mlflow.create_experiment(EXPERIENCE, artifact_location=(DOSSIER_MLFLOW / "artifacts").as_uri())
    mlflow.set_experiment(EXPERIENCE)


def predire(modele, df: DataFrame) -> DataFrame:
    """Colonnes label, rawPrediction et p (probabilité de retard), mises en cache."""
    return (modele.transform(df)
            .select("label", "rawPrediction", vector_to_array("probability")[1].alias("p")).cache())


def confusion(pred: DataFrame, seuils: list[float]) -> dict[float, dict]:
    """Matrice de confusion, précision, rappel et F1 pour chaque seuil."""
    y = F.col("label") == 1
    ligne = pred.agg(*[F.sum((c & (F.col("p") >= s)).cast("long")).alias(f"{n}{i}")
                       for i, s in enumerate(seuils) for n, c in (("tp", y), ("fp", ~y))],
                     F.sum(y.cast("long")).alias("pos"), F.count("*").alias("n")).first()
    res = {}
    for i, s in enumerate(seuils):
        tp, fp = ligne[f"tp{i}"], ligne[f"fp{i}"]
        fn = ligne["pos"] - tp
        res[s] = {"tp": tp, "fp": fp, "fn": fn, "tn": ligne["n"] - tp - fp - fn,
                  "precision": tp / (tp + fp) if tp + fp else 0.0, "recall": tp / ligne["pos"],
                  "f1": 2 * tp / (2 * tp + fp + fn)}
    return res


def meilleur_seuil(pred: DataFrame) -> float:
    """Seuil de probabilité qui maximise le F1. À choisir sur la validation, jamais sur le test."""
    c = confusion(pred, [round(0.05 + 0.01 * i, 2) for i in range(90)])
    return max(c, key=lambda s: c[s]["f1"])


def evaluer(pred: DataFrame, seuil: float) -> dict[str, float]:
    aires = {nom: BinaryClassificationEvaluator(metricName=m).evaluate(pred)
             for nom, m in (("auc_roc", "areaUnderROC"), ("pr_auc", "areaUnderPR"))}
    return {**aires, "seuil": seuil, **confusion(pred, [seuil])[seuil]}


def noms_features(df: DataFrame) -> list[str]:
    attrs = df.schema["features"].metadata["ml_attr"]["attrs"]
    noms = [a["name"] for a in sorted((a for g in attrs.values() for a in g), key=lambda a: a["idx"])]
    # StandardScaler renomme les colonnes num_std_0, num_std_1... : on remet les vrais noms
    vrais = {f"num_std_{i}": c for i, c in enumerate(NUMERIQUES)}
    return [vrais.get(n, n) for n in noms]


def enregistrer_importance(noms: list[str], valeurs, fichier: str) -> list[tuple[str, float]]:
    """Enregistre le poids de chaque feature dans MLflow et renvoie les plus importantes."""
    tri = sorted(zip(noms, (float(v) for v in valeurs)), key=lambda t: -abs(t[1]))
    mlflow.log_text("feature,valeur\n" + "\n".join(f"{n},{v:.6f}" for n, v in tri), fichier)
    return tri


def chemin_modele(nom: str) -> str:
    return Path(ROOT / "models" / nom).as_uri()
