"""
Étape J — Télécharge la météo horaire des 50 aéroports les plus fréquentés.

Source : Open-Meteo Historical Forecast (gratuit, sans clé). Ce sont des prévisions à
court terme archivées, et non des mesures faites après coup : une heure avant le départ,
on ne connaît qu'une prévision.

Un fichier par aéroport dans data/bronze/weather/ (heures en UTC). Un aéroport déjà
téléchargé n'est pas redemandé : le script peut être relancé après une coupure.

Usage : python scripts/fetch_weather.py
"""
import sys
import time
from pathlib import Path

import airportsdata
import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent.parent
BRONZE = ROOT / "data" / "bronze" / "bts"
SORTIE = ROOT / "data" / "bronze" / "weather"
URL = "https://historical-forecast-api.open-meteo.com/v1/forecast"
VARIABLES = ["wind_speed_10m", "wind_gusts_10m", "precipitation", "visibility", "temperature_2m", "weather_code"]
# Un jour de marge de chaque côté : les heures locales débordent en UTC
DEBUT, FIN = "2022-12-31", "2025-01-01"
N_AEROPORTS = 50
PAUSE = 8  # secondes entre deux demandes, pour respecter les limites du service gratuit


def top_aeroports(n: int) -> list[str]:
    vols = pd.concat([pd.read_parquet(f, columns=["Origin"]).Origin.value_counts() for f in BRONZE.glob("*.parquet")])
    return vols.groupby(level=0).sum().nlargest(n).index.tolist()


def telecharger(lat: float, lon: float) -> pd.DataFrame:
    params = {"latitude": lat, "longitude": lon, "start_date": DEBUT, "end_date": FIN,
              "hourly": ",".join(VARIABLES), "timezone": "UTC"}
    for essai in range(6):
        try:
            r = requests.get(URL, params=params, timeout=120)
            if r.status_code == 200:
                return pd.DataFrame(r.json()["hourly"])
            if r.status_code != 429 and r.status_code < 500:
                raise RuntimeError(f"Open-Meteo refuse la demande ({r.status_code}) : {r.text[:200]}")
            cause = f"code {r.status_code}"
        except (requests.ConnectionError, requests.Timeout) as e:
            cause = type(e).__name__
        attente = 60 * (essai + 1)
        print(f"    {cause}, nouvel essai dans {attente} s", flush=True)
        time.sleep(attente)
    raise RuntimeError("Open-Meteo ne répond pas. Relance le script plus tard : il reprendra où il s'est arrêté.")


def main() -> int:
    codes = top_aeroports(N_AEROPORTS)
    if not codes:
        print(f"ERREUR : aucun Parquet dans {BRONZE}")
        return 1
    SORTIE.mkdir(parents=True, exist_ok=True)
    infos = airportsdata.load("IATA")
    attendu = ((pd.Timestamp(FIN) - pd.Timestamp(DEBUT)).days + 1) * 24

    for i, code in enumerate(codes, 1):
        fichier = SORTIE / f"{code}.parquet"
        if fichier.exists():
            continue
        df = telecharger(infos[code]["lat"], infos[code]["lon"])
        if len(df) != attendu:
            print(f"ERREUR : {code} a {len(df)} heures au lieu de {attendu}")
            return 1
        df["time"] = pd.to_datetime(df["time"]).astype("datetime64[us]")
        df[VARIABLES] = df[VARIABLES].astype("float64")
        df.insert(0, "airport", code)
        # Écriture puis renommage : une coupure ne laisse pas de fichier incomplet
        temporaire = fichier.with_suffix(".tmp")
        df.to_parquet(temporaire, index=False)
        temporaire.replace(fichier)
        vides = df[VARIABLES].isna().mean().max()
        print(f"  {i:2}/{len(codes)} {code} : {len(df):,} heures, {vides:.1%} de valeurs vides au maximum", flush=True)
        time.sleep(PAUSE)

    print(f"\n{len(codes)} aéroports dans {SORTIE}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
