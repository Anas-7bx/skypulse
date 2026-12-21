"""
Étape Q : copie les tables Gold du dashboard (Delta) vers PostgreSQL, base « gold ».

Pourquoi : Superset ne sait pas lire Delta Lake. On lui sert donc une copie des petites tables
Gold (quelques centaines de milliers de lignes au plus) dans un Postgres, qu'il interroge en SQL.
Chaque table est remplacée en entier (mode overwrite) : l'export peut être relancé sans doublon.

Connexion : GOLD_JDBC_URL (par défaut le Postgres de Superset vu depuis le PC, port 5433),
utilisateur gold_ecriture (GOLD_ECRITURE_PASSWORD dans .env). Superset lit avec gold_lecture.

Usage :
  python spark_jobs/export_gold_to_postgres.py
  python spark_jobs/export_gold_to_postgres.py --tables kpi_carrier_monthly kpi_daily
"""
import argparse
import logging
import os
import sys

from pyspark.sql import functions as F

from common import build_spark, lake_path

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("export_gold_to_postgres")

POSTGRES_JDBC = "org.postgresql:postgresql:42.7.8"

TABLES = [
    "kpi_carrier_monthly",
    "kpi_airport_monthly",
    "kpi_route_monthly",
    "kpi_daily",
    "kpi_weekday_hour",
    "kpi_delay_causes",
    "predictions_live",
    "drift_metrics",
]


def preparer(nom: str, df):
    """Ajustements pour Superset."""
    if nom == "kpi_airport_monthly" and "state" in df.columns:
        # Code ISO 3166-2 (US-CA) attendu par la carte « Country Map » de Superset
        df = df.withColumn("state_iso", F.concat(F.lit("US-"), F.col("state")))
    return df


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--tables", nargs="+", choices=TABLES, default=TABLES)
    args = parser.parse_args()

    mot_de_passe = os.getenv("GOLD_ECRITURE_PASSWORD")
    if not mot_de_passe:
        log.error("GOLD_ECRITURE_PASSWORD manquant (voir .env.example)")
        return 1
    jdbc = {
        "url": os.getenv("GOLD_JDBC_URL", "jdbc:postgresql://127.0.0.1:5433/gold"),
        "user": os.getenv("GOLD_ECRITURE_USER", "gold_ecriture"),
        "password": mot_de_passe,
        "driver": "org.postgresql.Driver",
    }

    # Petites tables : 768 Mo suffisent. Dans Docker (3,7 Go pour Airflow + Superset + Kafka...),
    # les 1500 Mo habituels faisaient tuer Java par le noyau (OOM).
    os.environ["SPARK_DRIVER_MEMORY"] = os.getenv("EXPORT_DRIVER_MEMORY", "768m")
    spark = build_spark("export_gold_to_postgres", packages=[POSTGRES_JDBC])
    erreurs = 0
    try:
        for nom in args.tables:
            try:
                df = preparer(nom, spark.read.format("delta").load(lake_path("gold", nom)))
            except Exception as exc:  # table absente du lakehouse
                log.error("%-20s illisible : %s", nom, str(exc).splitlines()[0])
                erreurs += 1
                continue
            n = df.count()
            (df.write.format("jdbc").options(**jdbc, dbtable=f"public.{nom}", batchsize="5000")
               .option("truncate", "false")      # DROP + CREATE : suit les changements de colonnes
               .mode("overwrite").save())
            relu = spark.read.format("jdbc").options(**jdbc, dbtable=f"public.{nom}").load().count()
            statut = "OK" if relu == n else "ÉCART"
            if relu != n:
                erreurs += 1
            log.info("%-20s %7d lignes -> Postgres %7d  %s", nom, n, relu, statut)
    finally:
        spark.stop()
    if erreurs:
        log.error("%d table(s) en erreur", erreurs)
        return 1
    log.info("Export terminé : %d tables", len(args.tables))
    return 0


if __name__ == "__main__":
    sys.exit(main())
