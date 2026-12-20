"""
Étape E — Bronze vers Silver (BTS).

Lit les Parquet Bronze, les type, les nettoie, ajoute les colonnes dérivées et
écrit la table Delta silver/bts_flights, partitionnée par Year et Month.

Le traitement se fait mois par mois :
  - les types diffèrent d'un fichier Bronze à l'autre (int64 ou double) ;
  - un mois tient en mémoire sur un PC de 8 Go ;
  - relancer un mois remplace sa partition, sans créer de doublons.

Usage :
  python spark_jobs/bronze_to_silver_bts.py                  # les 24 mois
  python spark_jobs/bronze_to_silver_bts.py --mois 2023-01   # un seul mois
"""
import argparse
import logging
import sys
import time

from pandas.tseries.holiday import USFederalHolidayCalendar

from common import build_spark, lake_path
from schemas import SILVER_BTS_FLIGHTS, verifier_schema
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

DEBUT, FIN = "2023-01-01", "2024-12-31"
TOUS_LES_MOIS = [f"{a}-{m:02d}" for a in (2023, 2024) for m in range(1, 13)]

CLE = ["FlightDate", "Flight_Number_Reporting_Airline", "Reporting_Airline", "Origin"]

CAUSES = ["CarrierDelay", "WeatherDelay", "NASDelay", "SecurityDelay", "LateAircraftDelay"]

# Colonnes à valeurs entières, stockées en int8, int64 ou double en Bronze.
# DepTime, ArrTime, WheelsOff et WheelsOn restent des entiers hhmm en heure locale.
ENTIERS = [
    "Year", "Quarter", "Month", "DayofMonth", "DayOfWeek",
    "DOT_ID_Reporting_Airline", "Flight_Number_Reporting_Airline",
    "OriginAirportID", "DestAirportID",
    "DepTime", "DepDelay", "DepDel15", "DepartureDelayGroups", "TaxiOut", "WheelsOff",
    "WheelsOn", "TaxiIn", "ArrTime", "ArrDelay", "ArrDel15", "ArrivalDelayGroups",
    "Cancelled", "Diverted", "DivAirportLandings",
    "CRSElapsedTime", "ActualElapsedTime", "AirTime", "Distance", "DistanceGroup",
    *CAUSES,
]

# Guam et Saipan sont de l'autre côté de la ligne de changement de date.
OUEST_LIGNE_DATE = ["GUM", "SPN"]

log = logging.getLogger("bronze_to_silver_bts")


def jours_feries() -> list[str]:
    """Jours fériés fédéraux US : date réelle et date observée (si elle tombe un week-end)."""
    observes = USFederalHolidayCalendar().holidays(DEBUT, FIN).strftime("%Y-%m-%d")
    fixes = [f"{a}-{jour}" for a in (2023, 2024)
             for jour in ("01-01", "06-19", "07-04", "11-11", "12-25")]
    return sorted({*observes, *fixes})


def minutes(hhmm: str) -> Column:
    """1430 -> 870 minutes depuis minuit. 2400 -> 1440, donc 00:00 le lendemain."""
    c = F.col(hhmm).cast("int")
    return F.floor(c / 100) * 60 + c % 100


def horodatage(mins: Column) -> Column:
    """FlightDate + un nombre de minutes -> timestamp."""
    return F.timestamp_seconds(F.unix_timestamp(F.col("FlightDate").cast("timestamp")) + mins * 60)


def jour_arrivee() -> Column:
    """
    Nombre de jours entre FlightDate et la date d'arrivée prévue.

    Les heures sont locales : ATL 17:45 -> HSV 17:43 arrive le même jour, alors qu'une
    arrivée « avant » le départ fait penser au lendemain. On compare donc l'heure
    d'arrivée à départ + durée prévue ; l'écart restant est le décalage horaire.
    """
    dep, arr, duree = minutes("CRSDepTime"), minutes("CRSArrTime"), F.col("CRSElapsedTime")
    simple = (arr < dep).cast("int")
    jours = F.when(duree > 0, F.round((dep + duree - arr) / 1440)).otherwise(simple).cast("int")
    depuis = F.col("Origin").isin(OUEST_LIGNE_DATE)
    vers = F.col("Dest").isin(OUEST_LIGNE_DATE)
    return jours + F.when(vers & ~depuis, 1).when(depuis & ~vers, -1).otherwise(0)


def typer(df: DataFrame) -> DataFrame:
    df = df.drop("Flights")  # vaut toujours 1
    return df.withColumns({
        "FlightDate": F.to_date("FlightDate"),
        **{c: F.col(c).cast("int") for c in ENTIERS},
    })


def transformer(df: DataFrame) -> DataFrame:
    heure = F.floor(minutes("CRSDepTime") / 60) % 24
    feries = [F.lit(j).cast("date") for j in jours_feries()]
    return df.withColumns({
        # Cause vide = aucun retard de 15 min ou plus à expliquer
        **{c: F.coalesce(F.col(c), F.lit(0)) for c in CAUSES},
        "CRSDepTime": horodatage(minutes("CRSDepTime")),
        "CRSArrTime": horodatage(minutes("CRSArrTime") + jour_arrivee() * 1440),
        "Weekend": F.col("DayOfWeek").isin(6, 7),
        "TimeOfDay": F.when(heure.between(5, 11), "Morning")
                      .when(heure.between(12, 16), "Afternoon")
                      .when(heure.between(17, 20), "Evening")
                      .otherwise("Night"),
        "IsHoliday": F.col("FlightDate").isin(feries),
    })


def traiter_mois(spark, mois: str, cible: str) -> dict:
    annee, num = (int(x) for x in mois.split("-"))
    t0 = time.time()
    brut = typer(spark.read.parquet(lake_path("bronze", "bts", f"ontime_{annee}_{num:02d}.parquet")))

    hors_periode = (
        F.col("FlightDate").isNull() | ~F.col("FlightDate").between(DEBUT, FIN)
        | (F.year("FlightDate") != annee) | (F.month("FlightDate") != num)
    )
    sans_aeroport = F.col("Origin").isNull() | F.col("Dest").isNull()
    sans_avion = F.col("Tail_Number").isNull() | (F.trim("Tail_Number") == "")
    rejet = hors_periode | sans_aeroport | sans_avion

    def compte(condition):
        return F.coalesce(F.sum(condition.cast("int")), F.lit(0))

    s = brut.agg(
        F.count("*").alias("avant"),
        compte(hors_periode).alias("hors_periode"),
        compte(sans_aeroport).alias("sans_aeroport"),
        compte(sans_avion).alias("sans_avion"),
        compte(rejet).alias("rejets"),
    ).first().asDict()

    propre = transformer(brut.where(~rejet).dropDuplicates(CLE))
    (verifier_schema(propre, SILVER_BTS_FLIGHTS)
     .coalesce(1)
     .write.format("delta").mode("overwrite")
     .option("replaceWhere", f"Year = {annee} AND Month = {num}")
     .partitionBy("Year", "Month")
     .save(cible))

    s["apres"] = (spark.read.format("delta").load(cible)
                  .where((F.col("Year") == annee) & (F.col("Month") == num)).count())
    s["doublons"] = s["avant"] - s["rejets"] - s["apres"]
    log.info("%s : %s -> %s lignes (sans avion %s, sans aéroport %s, hors période %s, doublons %s) en %.0f s",
             mois, f"{s['avant']:,}", f"{s['apres']:,}", s["sans_avion"], s["sans_aeroport"],
             s["hors_periode"], s["doublons"], time.time() - t0)
    return s


def main() -> int:
    parser = argparse.ArgumentParser(description="Bronze vers Silver (BTS)")
    parser.add_argument("--mois", choices=TOUS_LES_MOIS, metavar="AAAA-MM",
                        help="ne traiter qu'un mois (ex. 2023-01)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    logging.getLogger("py4j").setLevel(logging.WARNING)

    t0 = time.time()
    cible = lake_path("silver", "bts_flights")
    spark = build_spark("bronze_to_silver_bts")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        stats = [traiter_mois(spark, m, cible) for m in ([args.mois] if args.mois else TOUS_LES_MOIS)]
    finally:
        spark.stop()

    avant, apres = (sum(s[k] for s in stats) for k in ("avant", "apres"))
    perte = (avant - apres) / avant
    log.info("TOTAL : %s -> %s lignes, %s supprimées (%.2f %%) en %.1f min",
             f"{avant:,}", f"{apres:,}", f"{avant - apres:,}", perte * 100, (time.time() - t0) / 60)
    log.info("Table Silver : %s", cible)
    if not args.mois and perte >= 0.01:
        log.error("Perte supérieure à 1 %% : critère de l'étape E non respecté")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
