"""
Étape V : mesures RGPD appliquées aux données OpenSky (seules données du projet pouvant
concerner une personne : un avion privé est rattachable à son propriétaire).

  python scripts/rgpd.py purger                    # durées de conservation : Bronze 90 j, Silver 365 j
  python scripts/rgpd.py pseudonymiser             # pseudonymise les lignes Silver écrites avant l'étape V
  python scripts/rgpd.py acces --icao24 a1b2c3     # droit d'accès : ce que le lakehouse contient sur un avion
  python scripts/rgpd.py supprimer --icao24 a1b2c3 # droit à l'effacement (Bronze + Silver)
  ... --vacuum                                     # efface aussi les anciens fichiers Delta (plus de 7 jours)

Les suppressions Delta sont journalisées : les fichiers retirés restent récupérables (« time
travel ») jusqu'au VACUUM, qui les efface physiquement. Le topic Kafka garde lui-même les
messages 7 jours au plus (KAFKA_LOG_RETENTION_HOURS=168).
Le DAG Airflow maintenance_rgpd lance « purger --vacuum » chaque semaine.
"""
import argparse
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark_jobs"))
from common import build_spark, lake_path  # noqa: E402

log = logging.getLogger("rgpd")

BRONZE = ("bronze", "opensky")
SILVER = ("silver", "opensky_states")
RETENTION = {BRONZE: ("ingest_date", 90), SILVER: ("snapshot_date", 365)}
SEL = os.getenv("OPENSKY_PSEUDO_SEL", "")


def pseudonyme_sql(expr: str) -> str:
    """Même calcul que pseudonyme() de bronze_to_silver_opensky.py, en SQL."""
    sel = SEL.replace("'", "''")
    return f"concat('h:', substring(sha2(concat('{sel}', {expr}), 256), 1, 16))"


def existe(spark, table) -> bool:
    from delta.tables import DeltaTable
    return DeltaTable.isDeltaTable(spark, lake_path(*table))


def nettoyer(spark, table, vacuum: bool) -> None:
    if vacuum:
        spark.sql(f"VACUUM delta.`{lake_path(*table)}` RETAIN 168 HOURS")
        log.info("%s : VACUUM fait (fichiers retirés depuis plus de 7 jours effacés)", "/".join(table))


def purger(spark, vacuum: bool) -> None:
    for table, (colonne, jours) in RETENTION.items():
        if not existe(spark, table):
            continue
        avant = spark.read.format("delta").load(lake_path(*table)).count()
        spark.sql(f"DELETE FROM delta.`{lake_path(*table)}` WHERE {colonne} < date_sub(current_date(), {jours})")
        apres = spark.read.format("delta").load(lake_path(*table)).count()
        log.info("%-22s conservation %3d j : %d lignes supprimées, %d restantes",
                 "/".join(table), jours, avant - apres, apres)
        nettoyer(spark, table, vacuum)


def pseudonymiser(spark) -> None:
    chemin = lake_path(*SILVER)
    if "pseudonymise" not in spark.read.format("delta").load(chemin).columns:
        spark.sql(f"ALTER TABLE delta.`{chemin}` ADD COLUMNS (pseudonymise BOOLEAN)")
    cible = "airline_icao IS NULL AND icao24 NOT LIKE 'h:%'"
    n = spark.read.format("delta").load(chemin).where(cible).count()
    spark.sql(f"""UPDATE delta.`{chemin}` SET
                    callsign = CASE WHEN callsign IS NULL THEN NULL ELSE {pseudonyme_sql('callsign')} END,
                    icao24 = {pseudonyme_sql('icao24')}, pseudonymise = true
                  WHERE {cible}""")
    spark.sql(f"UPDATE delta.`{chemin}` SET pseudonymise = false WHERE pseudonymise IS NULL")
    log.info("silver/opensky_states : %d lignes d'avions privés pseudonymisées", n)


def filtres(icao24: str) -> dict:
    """Comment retrouver un avion dans chaque table (en clair en Bronze, pseudonymisé ou non en Silver)."""
    code = icao24.lower().replace("'", "")
    return {BRONZE: f"key = '{code}'",
            SILVER: f"icao24 IN ('{code}', {pseudonyme_sql(repr(code))})"}


def acces(spark, icao24: str) -> None:
    for table, condition in filtres(icao24).items():
        if not existe(spark, table):
            continue
        df = spark.read.format("delta").load(lake_path(*table)).where(condition)
        n = df.count()
        print(f"\n{'/'.join(table)} : {n} ligne(s)")
        if n:
            colonnes = [c for c in ("snapshot_time", "callsign", "latitude", "longitude", "baro_altitude_m",
                                    "ingest_time", "value") if c in df.columns]
            df.select(*colonnes).orderBy(colonnes[0]).show(10, truncate=80)


def supprimer(spark, icao24: str, vacuum: bool) -> None:
    for table, condition in filtres(icao24).items():
        if not existe(spark, table):
            continue
        avant = spark.read.format("delta").load(lake_path(*table)).where(condition).count()
        spark.sql(f"DELETE FROM delta.`{lake_path(*table)}` WHERE {condition}")
        log.info("%-22s %d ligne(s) supprimée(s) pour l'avion %s", "/".join(table), avant, icao24)
        nettoyer(spark, table, vacuum)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["purger", "pseudonymiser", "acces", "supprimer"])
    parser.add_argument("--icao24", help="adresse du transpondeur (6 caractères hexadécimaux)")
    parser.add_argument("--vacuum", action="store_true", help="effacer physiquement les anciens fichiers")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    if not SEL:
        log.error("OPENSKY_PSEUDO_SEL manquant dans .env")
        return 1
    if args.action in ("acces", "supprimer") and not args.icao24:
        parser.error("--icao24 est obligatoire pour acces et supprimer")

    spark = build_spark("rgpd")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        if args.action == "purger":
            purger(spark, args.vacuum)
        elif args.action == "pseudonymiser":
            pseudonymiser(spark)
        elif args.action == "acces":
            acces(spark, args.icao24)
        else:
            supprimer(spark, args.icao24, args.vacuum)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
