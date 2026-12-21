"""
Télécharge les données BTS On-Time Performance pour 2023-2024,
filtre les colonnes utiles au projet et convertit en Parquet.

Un mois déjà converti n'est pas retéléchargé. Code de sortie 1 si un mois échoue
(utile pour Airflow, qui arrête alors le pipeline).

Usage : python scripts/ingest_bts.py [--mois 2024-12]
"""
import argparse
import sys
import requests
import zipfile
import pandas as pd
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

# ============ CONFIG ============
OUTPUT_DIR = Path("./data/raw/bts")
PARQUET_DIR = Path("./data/bronze/bts")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
PARQUET_DIR.mkdir(parents=True, exist_ok=True)

BASE = "https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present"

YEARS = [2023, 2024]
MONTHS = list(range(1, 13))

COLUMNS = [
    "Year", "Quarter", "Month", "DayofMonth", "DayOfWeek", "FlightDate",
    "Reporting_Airline", "DOT_ID_Reporting_Airline", "Operating_Airline",
    "Tail_Number", "Flight_Number_Reporting_Airline",
    "Origin", "OriginAirportID", "OriginCityName", "OriginState", "OriginStateName",
    "Dest", "DestAirportID", "DestCityName", "DestState", "DestStateName",
    "CRSDepTime", "DepTime", "DepDelay", "DepDel15",
    "DepartureDelayGroups", "DepTimeBlk", "TaxiOut", "WheelsOff",
    "CRSArrTime", "ArrTime", "ArrDelay", "ArrDel15",
    "ArrivalDelayGroups", "ArrTimeBlk", "TaxiIn", "WheelsOn",
    "Cancelled", "CancellationCode", "Diverted", "DivAirportLandings",
    "CRSElapsedTime", "ActualElapsedTime", "AirTime",
    "Distance", "DistanceGroup", "Flights",
    "CarrierDelay", "WeatherDelay", "NASDelay",
    "SecurityDelay", "LateAircraftDelay",
]


def process(year_month):
    year, month = year_month
    zip_path = OUTPUT_DIR / f"ontime_{year}_{month:02d}.zip"
    parquet_path = PARQUET_DIR / f"ontime_{year}_{month:02d}.parquet"

    if parquet_path.exists():
        print(f"[=] Skip {year}-{month:02d} (deja converti)")
        return True

    if not zip_path.exists():
        url = f"{BASE}_{year}_{month}.zip"
        print(f"[>] Telechargement {year}-{month:02d}...")
        try:
            r = requests.get(url, stream=True, timeout=180)
            if r.status_code != 200:
                print(f"[!] {year}-{month:02d} : HTTP {r.status_code}")
                return False
            with open(zip_path, "wb") as f:
                for chunk in r.iter_content(8192):
                    f.write(chunk)
        except Exception as e:
            print(f"[X] {year}-{month:02d} telechargement : {e}")
            return False

    try:
        with zipfile.ZipFile(zip_path) as z:
            csv_name = [n for n in z.namelist() if n.endswith(".csv")][0]
            with z.open(csv_name) as f:
                df = pd.read_csv(
                    f,
                    usecols=lambda c: c in COLUMNS,
                    low_memory=False,
                )

        df["FlightDate"] = pd.to_datetime(df["FlightDate"])
        for col in ["Cancelled", "Diverted", "DepDel15", "ArrDel15"]:
            if col in df.columns:
                df[col] = df[col].astype("Int8")

        df.to_parquet(parquet_path, engine="pyarrow", compression="snappy")

        mb_zip = zip_path.stat().st_size / 1024 / 1024
        mb_pq = parquet_path.stat().st_size / 1024 / 1024
        print(f"[OK] {year}-{month:02d} : {len(df):,} vols | "
              f"ZIP {mb_zip:.0f} Mo -> Parquet {mb_pq:.0f} Mo")
        return True

    except Exception as e:
        print(f"[X] {year}-{month:02d} conversion : {e}")
        return False


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Téléchargement BTS vers Bronze (Parquet)")
    parser.add_argument("--mois", metavar="AAAA-MM", help="un seul mois (ex. 2024-12)")
    args = parser.parse_args()
    if args.mois:
        tasks = [tuple(int(x) for x in args.mois.split("-"))]
    else:
        tasks = [(y, m) for y in YEARS for m in MONTHS]
    print(f"Traitement de {len(tasks)} mois (4 workers paralleles)...\n")
    with ThreadPoolExecutor(max_workers=4) as pool:
        resultats = list(pool.map(process, tasks))

    parquets = list(PARQUET_DIR.glob("*.parquet"))
    total_mb = sum(p.stat().st_size for p in parquets) / 1024 / 1024
    print(f"\n==> Termine : {len(parquets)} fichiers Parquet, {total_mb:.0f} Mo total")
    if not all(resultats):
        print("ERREUR : au moins un mois n'a pas pu être téléchargé ou converti")
        sys.exit(1)
