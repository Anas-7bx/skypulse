"""
Étape U : catalogue de métadonnées dans les tables Delta elles-mêmes.

Pour chaque table du lakehouse, ajoute des propriétés Delta (ALTER TABLE ... SET TBLPROPERTIES) :
description, propriétaire, couche, source, script producteur, tables amont (lignage), présence de
données personnelles. Elles se relisent avec `DESCRIBE DETAIL` ou `SHOW TBLPROPERTIES`, et sont
reprises dans docs/data_catalog.md.

Une propriété Delta est une simple écriture dans le journal _delta_log : les données ne sont pas
touchées. Les tables absentes de LAKE_PATH sont ignorées (le PC local ne contient pas les tables ML,
calculées sur le PC bureau ; relancer le script là-bas pour les annoter).
Arrêter le job de streaming avant : il écrit dans bronze/opensky et silver/opensky_states.

Usage :
  python scripts/catalogue_delta.py            # annote les tables puis affiche le résumé
  python scripts/catalogue_delta.py --lecture  # affiche seulement le résumé (aucune écriture)
"""
import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark_jobs"))
from common import build_spark, lake_path  # noqa: E402

log = logging.getLogger("catalogue_delta")

# table -> (propriétaire, description, script producteur, tables amont, données personnelles)
CATALOGUE = {
    "bronze/opensky": ("R1", "Messages bruts OpenSky lus dans Kafka (JSON + position Kafka)",
                       "spark_jobs/bronze_to_silver_opensky.py", "kafka:opensky-states", "icao24, callsign"),
    "bronze/weather": ("R2", "Météo horaire Open-Meteo des 50 plus grands aéroports",
                       "scripts/fetch_weather.py", "api:open-meteo", "non"),
    "silver/bts_flights": ("R1", "Vols BTS nettoyés et typés, 1 ligne par vol (2023-2024)",
                           "spark_jobs/bronze_to_silver_bts.py", "bronze/bts", "Tail_Number"),
    "silver/opensky_states": ("R1", "Positions d'avions typées, 1 ligne par avion et par instantané",
                              "spark_jobs/bronze_to_silver_opensky.py", "bronze/opensky", "icao24, callsign"),
    "gold/features_ml": ("R2", "Features ML connues 1 h avant le départ, cible DepDel15",
                         "spark_jobs/silver_to_gold_features.py", "silver/bts_flights", "Tail_Number"),
    "gold/features_ml_meteo": ("R2", "features_ml + 14 colonnes météo au départ et à l'arrivée",
                               "spark_jobs/join_weather.py", "gold/features_ml, bronze/weather", "Tail_Number"),
    "gold/ml_train": ("R2", "Jeu d'entraînement (2023-01-02 -> 2024-08-31)", "spark_jobs/prepare_ml_dataset.py",
                      "gold/features_ml_meteo", "non"),
    "gold/ml_val": ("R2", "Jeu de validation (sept.-oct. 2024)", "spark_jobs/prepare_ml_dataset.py",
                    "gold/features_ml_meteo", "non"),
    "gold/ml_test": ("R2", "Jeu de test (nov.-déc. 2024)", "spark_jobs/prepare_ml_dataset.py",
                     "gold/features_ml_meteo", "non"),
    "gold/kpi_carrier_monthly": ("R2", "KPI de retard par compagnie et par mois", "spark_jobs/silver_to_gold_kpi.py",
                                 "silver/bts_flights", "non"),
    "gold/kpi_airport_monthly": ("R2", "KPI de retard par aéroport de départ et par mois (avec coordonnées)",
                                 "spark_jobs/silver_to_gold_kpi.py", "silver/bts_flights", "non"),
    "gold/kpi_route_monthly": ("R2", "KPI de retard par route (origine-destination) et par mois",
                               "spark_jobs/silver_to_gold_kpi.py", "silver/bts_flights", "non"),
    "gold/kpi_daily": ("R2", "KPI de retard par jour, avec moyennes glissantes sur 7 jours",
                       "spark_jobs/silver_to_gold_kpi.py", "silver/bts_flights", "non"),
    "gold/kpi_weekday_hour": ("R2", "Taux de retard par compagnie, mois, jour de semaine et heure de départ",
                              "spark_jobs/silver_to_gold_kpi.py", "silver/bts_flights", "non"),
    "gold/kpi_delay_causes": ("R2", "Minutes de retard par cause (compagnie, météo, NAS, sécurité, avion)",
                              "spark_jobs/silver_to_gold_kpi.py", "silver/bts_flights", "non"),
    "gold/predictions_live": ("R2", "Probabilité de retard des vols de l'heure suivante (modèle staging)",
                              "spark_jobs/predict_upcoming_flights.py",
                              "gold/features_ml_meteo, mlflow:vols_delay_predictor", "Tail_Number"),
    "gold/drift_metrics": ("R2", "Dérive (PSI) des features sur 7 jours par rapport à l'entraînement",
                           "spark_jobs/predict_upcoming_flights.py", "gold/features_ml_meteo, gold/ml_train", "non"),
}


def echapper(texte: str) -> str:
    return texte.replace("'", "\\'")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--lecture", action="store_true", help="n'écrit rien, affiche seulement le résumé")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)

    spark = build_spark("catalogue_delta")
    spark.sparkContext.setLogLevel("ERROR")
    from delta.tables import DeltaTable

    lignes = []
    try:
        for table, (proprio, description, script, amont, perso) in CATALOGUE.items():
            chemin = lake_path(*table.split("/"))
            if not DeltaTable.isDeltaTable(spark, chemin):
                log.info("%-26s absente de %s : ignorée", table, lake_path())
                continue
            if not args.lecture:
                proprietes = {"comment": description, "skypulse.proprietaire": proprio,
                              "skypulse.couche": table.split("/")[0], "skypulse.produite_par": script,
                              "skypulse.lignage_amont": amont, "skypulse.donnees_personnelles": perso}
                valeurs = ", ".join(f"'{k}' = '{echapper(v)}'" for k, v in proprietes.items())
                spark.sql(f"ALTER TABLE delta.`{chemin}` SET TBLPROPERTIES ({valeurs})")
            detail = spark.sql(f"DESCRIBE DETAIL delta.`{chemin}`").first()
            colonnes = len(spark.read.format("delta").load(chemin).columns)
            n = spark.read.format("delta").load(chemin).count()
            lignes.append((table, colonnes, n, detail["sizeInBytes"] / 1e6,
                           detail["description"] or detail["properties"].get("comment", "")))
    finally:
        spark.stop()

    print(f"\n{'table':26s} {'colonnes':>8s} {'lignes':>12s} {'Mo':>8s}  description")
    for table, colonnes, n, mo, description in lignes:
        print(f"{table:26s} {colonnes:8d} {n:12,d} {mo:8.1f}  {description}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
