"""
Maintenance du lakehouse : compacte les petits fichiers des tables Delta alimentées en continu.

Le streaming OpenSky ajoute un fichier Parquet toutes les 30 s (et predict_eta_live.py un par minute) :
au bout d'une journée, plus de 1 000 fichiers de ~80 Ko par table, et chaque lecture ralentit.
OPTIMIZE regroupe ces fichiers (cible Delta : 1 Go) ; seules les partitions des jours terminés sont
compactées, pour ne pas travailler sur celle que le streaming remplit encore (les ajouts du streaming
ne sont de toute façon pas en conflit avec OPTIMIZE).
VACUUM (option --vacuum) efface ensuite les anciens fichiers retirés depuis plus de 7 jours.

Usage :
  python scripts/maintenance_lakehouse.py            # OPTIMIZE des jours terminés
  python scripts/maintenance_lakehouse.py --vacuum   # + VACUUM (7 jours de rétention)
  python scripts/maintenance_lakehouse.py --tout     # compacte aussi la partition du jour
DAG Airflow : maintenance_lakehouse (chaque jour à 02:30 UTC).
"""
import argparse
import logging
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark_jobs"))
from common import build_spark, lake_path  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("maintenance_lakehouse")

# (couche, table, colonne de partition)
TABLES = [
    ("bronze", "opensky", "ingest_date"),
    ("silver", "opensky_states", "snapshot_date"),
    ("gold", "eta_predictions", "prediction_date"),
    ("gold", "eta_evaluation", "prediction_date"),
]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--vacuum", action="store_true", help="efface les fichiers retirés depuis plus de 7 jours")
    parser.add_argument("--tout", action="store_true", help="compacte aussi la partition du jour en cours")
    args = parser.parse_args()

    from delta.tables import DeltaTable
    spark = build_spark("maintenance_lakehouse")
    spark.sparkContext.setLogLevel("ERROR")
    erreurs = 0
    try:
        for couche, nom, partition in TABLES:
            chemin = lake_path(couche, nom)
            if not DeltaTable.isDeltaTable(spark, chemin):
                log.info("%-22s absente : ignorée", f"{couche}/{nom}")
                continue
            try:
                t0 = time.time()
                table = DeltaTable.forPath(spark, chemin)
                avant = table.detail().select("numFiles", "sizeInBytes").first()
                optimiseur = table.optimize()
                if not args.tout:
                    optimiseur = optimiseur.where(f"{partition} < current_date()")
                optimiseur.executeCompaction()
                apres = table.detail().select("numFiles").first()["numFiles"]
                log.info("%-22s OPTIMIZE : %5d -> %5d fichiers (%.1f Mo) en %.0f s", f"{couche}/{nom}",
                         avant["numFiles"], apres, avant["sizeInBytes"] / 1e6, time.time() - t0)
                if args.vacuum:
                    table.vacuum(168)
                    log.info("%-22s VACUUM fait (fichiers retirés depuis plus de 7 jours effacés)", f"{couche}/{nom}")
            except Exception as exc:  # une table en échec n'empêche pas les autres
                log.error("%-22s échec : %s", f"{couche}/{nom}", str(exc).splitlines()[0])
                erreurs += 1
    finally:
        spark.stop()
    return 1 if erreurs else 0


if __name__ == "__main__":
    sys.exit(main())
