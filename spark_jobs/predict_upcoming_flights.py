"""
Étape N — Prédit le risque de retard des vols qui partent bientôt.

Charge models:/vols_delay_predictor@staging, sélectionne les vols prévus après « maintenant »
dans la fenêtre choisie et écrit gold/predictions_live, partitionnée par date de prédiction.

Le modèle prédit 1 h avant le départ, avec les informations connues à ce moment-là. La
fenêtre est donc limitée à 60 min : pour un vol prévu dans 2 h, les features utiliseraient
des informations encore inconnues « maintenant ».

Sans flux de vols en direct (étape G), « maintenant » est une date de l'historique, ce qui
permet aussi de comparer les prédictions avec ce qui s'est réellement passé.

Calcule enfin la dérive : distribution des features des 7 derniers jours comparée à l'entraînement (PSI),
hors variables de calendrier.

Usage : python spark_jobs/predict_upcoming_flights.py --maintenant "2024-12-20 14:00"
"""
import argparse
import json
import logging
import sys
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import xgboost as xgb
from common import build_spark, lake_path
from ml_utils import configurer_mlflow, mlflow
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType, DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)
from register_model import ALIAS, NOM_REGISTRE
from silver_to_gold_features import HORIZON, ajouter_heure_utc

PSI_ALERTE = 0.25  # au-delà, la distribution a nettement changé
JOURS_DERIVE = 7  # la dérive se mesure sur les 7 jours complets précédents, pas sur une seule heure
# Variables de calendrier : leur distribution change par construction (une heure, un mois...), pas une dérive
CALENDRIER = {"dep_minute_of_day", "TimeOfDay", "DayOfWeek", "Month", "Weekend", "IsHoliday"}
# Variables lentes (taux sur 30 jours, température) : presque constantes sur une semaine, donc leur PSI
# dépasse le seuil même sur une semaine d'entraînement (testé sur mars 2024). On les garde dans la table,
# mais sans alerte.


def est_lente(feature: str) -> bool:
    return feature.endswith("_rate_30d") or feature.endswith("_temperature_2m")


SCHEMA_PREDICTIONS = StructType([StructField(n, t) for n, t in (
    ("flight_id", StringType()), ("prediction_time", TimestampType()), ("prediction_date", DateType()),
    ("FlightDate", DateType()), ("CRSDepTime", TimestampType()), ("Reporting_Airline", StringType()),
    ("Flight_Number_Reporting_Airline", IntegerType()), ("Tail_Number", StringType()),
    ("Origin", StringType()), ("Dest", StringType()),
    ("predicted_delay_proba", DoubleType()), ("predicted_label", IntegerType()),
    ("actual_DepDel15", IntegerType()), ("model_version", StringType()),
)])

log = logging.getLogger("predict_upcoming_flights")


CATEGORIES_DETAIL = 15  # catégories gardées dans le détail (les plus contributrices), le reste regroupé


def psi(reference: dict, valeurs: pd.Series) -> tuple[float, dict]:
    """
    Population Stability Index entre l'entraînement et le lot : 0 = même distribution,
    au-delà de 0,25 = dérive importante. Mêmes intervalles que dans register_model.py.
    Renvoie aussi le détail par tranche (parts attendue / observée, contribution au PSI),
    affiché par le portail (« Voir détail » de la page Modèle).
    """
    if "bornes" in reference:
        nombres = valeurs.astype(float)
        tranche = np.searchsorted(reference["bornes"], nombres.to_numpy(), side="right")
        attendu = np.array(reference["parts"])
        observe = np.bincount(tranche, minlength=len(attendu)) / len(valeurs)
        etiquettes = None
    else:
        cles = sorted(set(reference["parts"]) | set(valeurs.astype(str)))
        attendu = np.array([reference["parts"].get(k, 0.0) for k in cles])
        observe = valeurs.astype(str).value_counts(normalize=True).reindex(cles, fill_value=0).to_numpy()
        etiquettes = cles
    brut_attendu, brut_observe = attendu, observe
    attendu, observe = np.clip(attendu, 1e-4, None), np.clip(observe, 1e-4, None)
    contributions = (observe - attendu) * np.log(observe / attendu)
    detail = {"n": int(len(valeurs)), "attendu": brut_attendu.round(5).tolist(), "observe": brut_observe.round(5).tolist(),
              "contribution": contributions.round(5).tolist()}
    if etiquettes is None:
        detail["genre"] = "numerique"
        detail["bornes"] = [float(b) for b in reference["bornes"]]
        detail["recent"] = {k: (None if pd.isna(v) else round(float(v), 4)) for k, v in
                            (("moyenne", nombres.mean()), ("mediane", nombres.median()),
                             ("min", nombres.min()), ("max", nombres.max()))}
    else:
        # Beaucoup de catégories (aéroports) : on garde les plus contributrices, le reste en « Autres »
        detail["genre"] = "categoriel"
        ordre = np.argsort(-contributions)
        garde, reste = ordre[:CATEGORIES_DETAIL], ordre[CATEGORIES_DETAIL:]
        detail["categories"] = [etiquettes[i] for i in garde]
        for k in ("attendu", "observe", "contribution"):
            v = np.array(detail[k])
            detail[k] = v[garde].round(5).tolist() + ([round(float(v[reste].sum()), 5)] if len(reste) else [])
        if len(reste):
            detail["categories"].append(f"Autres ({len(reste)})")
    return float(contributions.sum()), detail


def main() -> int:
    parser = argparse.ArgumentParser(description="Prédictions des vols à venir")
    parser.add_argument("--maintenant", required=True, help='heure UTC, ex. "2024-12-20 14:00"')
    parser.add_argument("--fenetre", type=int, default=HORIZON, help="minutes après maintenant (max 60)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    for bruyant in ("py4j", "alembic", "mlflow"):
        logging.getLogger(bruyant).setLevel(logging.WARNING)
    if not 0 < args.fenetre <= HORIZON:
        log.error("La fenêtre doit être comprise entre 1 et %d minutes", HORIZON)
        return 1
    maintenant = datetime.strptime(args.maintenant, "%Y-%m-%d %H:%M")
    fin = maintenant + timedelta(minutes=args.fenetre)

    # Modèle, features, seuil et distributions de référence, depuis le registre MLflow
    configurer_mlflow()
    client = mlflow.MlflowClient()
    version = client.get_model_version_by_alias(NOM_REGISTRE, ALIAS)
    modele = mlflow.xgboost.load_model(f"models:/{NOM_REGISTRE}@{ALIAS}")
    infos = json.loads(mlflow.artifacts.load_text(f"runs:/{version.run_id}/model_infos/infos.json"))
    ref = json.loads(mlflow.artifacts.load_text(f"runs:/{version.run_id}/model_infos/reference.json"))
    features, categories = infos["features"], infos["categories"]
    table = "features_ml_meteo" if any(f.endswith("_weather") for f in features) else "features_ml"

    spark = build_spark("predict_upcoming_flights")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        debut_s, fin_s = (int((d - datetime(1970, 1, 1)).total_seconds()) for d in (maintenant, fin))
        jours = [(maintenant + timedelta(days=d)).date() for d in (-1, 0, 1)]
        vols = (ajouter_heure_utc(spark.read.format("delta").load(lake_path("gold", table))
                                  .where(F.col("FlightDate").isin(jours)))
                .where((F.col("dep_utc") >= debut_s) & (F.col("dep_utc") < fin_s)))
        rangs = vols.collect()
        if not rangs:
            log.warning("Aucun vol prévu entre %s et %s UTC", maintenant, fin)
            return 0
        df = pd.DataFrame([r.asDict() for r in rangs])
        x = df[features].copy()
        for c, valeurs in categories.items():
            x[c] = pd.Categorical(x[c], categories=valeurs)
        numeriques = [f for f in features if f not in categories]
        x[numeriques] = x[numeriques].astype("float32")
        proba = modele.predict(xgb.DMatrix(x, enable_categorical=True))

        lignes = [(
            f"{r.FlightDate}_{r.Reporting_Airline}_{r.Flight_Number_Reporting_Airline}_{r.Origin}",
            maintenant, maintenant.date(), r.FlightDate, r.CRSDepTime, r.Reporting_Airline,
            r.Flight_Number_Reporting_Airline, r.Tail_Number, r.Origin, r.Dest,
            float(p), int(p >= infos["seuil"]), r.DepDel15, str(version.version),
        ) for r, p in zip(rangs, proba)]
        cible = lake_path("gold", "predictions_live")
        (spark.createDataFrame(lignes, SCHEMA_PREDICTIONS).write.format("delta").mode("overwrite")
         .option("replaceWhere", f"prediction_date = '{maintenant.date()}' AND prediction_time = '{maintenant}'")
         .partitionBy("prediction_date").save(cible))

        semaine = [(maintenant - timedelta(days=d)).date() for d in range(1, JOURS_DERIVE + 1)]
        suivies = [f for f in features if f not in CALENDRIER]
        recents = (spark.read.format("delta").load(lake_path("gold", table))
                   .where(F.col("FlightDate").isin(semaine)).select(*suivies).toPandas())
        calculs = {f: psi(ref[f], recents[f]) for f in suivies}
        derive = {f: v for f, (v, _) in calculs.items()}
        spark.createDataFrame([(maintenant, maintenant.date(), f, "lente" if est_lente(f) else "rapide", v,
                                v > PSI_ALERTE and not est_lente(f),
                                json.dumps(dict(d, jours=JOURS_DERIVE, seuil=PSI_ALERTE), ensure_ascii=False))
                               for f, (v, d) in calculs.items()],
                              "prediction_time timestamp, prediction_date date, feature string, type string, "
                              "psi double, alerte boolean, detail string") \
            .write.format("delta").mode("overwrite") \
            .option("mergeSchema", "true") \
            .option("replaceWhere", f"prediction_date = '{maintenant.date()}' AND prediction_time = '{maintenant}'") \
            .partitionBy("prediction_date").save(lake_path("gold", "drift_metrics"))
    finally:
        spark.stop()

    pred = np.array([l[11] for l in lignes])
    reel = df["DepDel15"].to_numpy()
    log.info("%d vols entre %s et %s UTC, modèle %s v%s", len(df), maintenant, fin, NOM_REGISTRE, version.version)
    log.info("Retards prédits : %d | réels : %d | bien prédits : %d / %d", pred.sum(), reel.sum(),
             int((pred == reel).sum()), len(df))
    for r in sorted(lignes, key=lambda l: -l[10])[:5]:
        log.info("  %-28s %s -> %s  départ %s  risque %.0f %%  (réel : %s)", r[0], r[8], r[9], r[4].strftime("%H:%M"),
                 r[10] * 100, "retard" if r[12] else "à l'heure")
    alertes = {f: round(v, 2) for f, v in derive.items() if v > PSI_ALERTE and not est_lente(f)}
    log.info("PSI des variables lentes (sans alerte) : %s",
             {f: round(v, 2) for f, v in derive.items() if est_lente(f)})
    if alertes:
        log.warning("Dérive sur %d vols des %d derniers jours (PSI > %.2f) : %s",
                    len(recents), JOURS_DERIVE, PSI_ALERTE, alertes)
    else:
        rapides = {f: v for f, v in derive.items() if not est_lente(f)}
        log.info("Pas de dérive sur %d vols des %d derniers jours : PSI maximal %.3f (%s)", len(recents),
                 JOURS_DERIVE, max(rapides.values()), max(rapides, key=rapides.get))
    return 0


if __name__ == "__main__":
    sys.exit(main())
