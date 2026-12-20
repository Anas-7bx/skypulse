"""Schémas explicites des tables du lakehouse, vérifiés avant chaque écriture."""
from pyspark.sql import DataFrame
from pyspark.sql.types import (
    BooleanType, DateType, DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)

_int, _str, _bool = IntegerType(), StringType(), BooleanType()


def _schema(*colonnes) -> StructType:
    return StructType([StructField(nom, type_) for nom, type_ in colonnes])


SILVER_BTS_FLIGHTS = _schema(
    # Temps
    ("Year", _int), ("Quarter", _int), ("Month", _int), ("DayofMonth", _int), ("DayOfWeek", _int),
    ("FlightDate", DateType()),
    # Compagnie et avion
    ("Reporting_Airline", _str), ("DOT_ID_Reporting_Airline", _int), ("Tail_Number", _str),
    ("Flight_Number_Reporting_Airline", _int),
    # Origine et destination
    ("OriginAirportID", _int), ("Origin", _str), ("OriginCityName", _str), ("OriginState", _str),
    ("OriginStateName", _str),
    ("DestAirportID", _int), ("Dest", _str), ("DestCityName", _str), ("DestState", _str),
    ("DestStateName", _str),
    # Départ
    ("CRSDepTime", TimestampType()), ("DepTime", _int), ("DepDelay", _int), ("DepDel15", _int),
    ("DepartureDelayGroups", _int), ("DepTimeBlk", _str), ("TaxiOut", _int), ("WheelsOff", _int),
    # Arrivée
    ("WheelsOn", _int), ("TaxiIn", _int), ("CRSArrTime", TimestampType()), ("ArrTime", _int),
    ("ArrDelay", _int), ("ArrDel15", _int), ("ArrivalDelayGroups", _int), ("ArrTimeBlk", _str),
    # Annulations et déroutements
    ("Cancelled", _int), ("CancellationCode", _str), ("Diverted", _int),
    # Durées et distance
    ("CRSElapsedTime", _int), ("ActualElapsedTime", _int), ("AirTime", _int), ("Distance", _int),
    ("DistanceGroup", _int),
    # Causes de retard
    ("CarrierDelay", _int), ("WeatherDelay", _int), ("NASDelay", _int), ("SecurityDelay", _int),
    ("LateAircraftDelay", _int),
    ("DivAirportLandings", _int),
    # Colonnes dérivées
    ("Weekend", _bool), ("TimeOfDay", _str), ("IsHoliday", _bool),
)

GOLD_FEATURES_ML = _schema(
    # Identifiants, à ne pas donner au modèle
    ("FlightDate", DateType()), ("CRSDepTime", TimestampType()), ("Tail_Number", _str),
    ("Flight_Number_Reporting_Airline", _int),
    # Vol et calendrier
    ("Reporting_Airline", _str), ("Origin", _str), ("Dest", _str),
    ("Year", _int), ("Month", _int), ("DayOfWeek", _int), ("dep_minute_of_day", _int),
    ("TimeOfDay", _str), ("Weekend", _bool), ("IsHoliday", _bool),
    ("Distance", _int), ("CRSElapsedTime", _int),
    # Historique sur les 30 jours précédents
    ("carrier_delay_rate_30d", DoubleType()), ("route_delay_rate_30d", DoubleType()),
    ("origin_delay_rate_30d", DoubleType()), ("dest_delay_rate_30d", DoubleType()),
    # Situation du jour, connue à l'heure de la prédiction
    ("origin_hourly_load", _int),
    ("origin_delay_rate_3h", DoubleType()), ("carrier_delay_rate_3h", DoubleType()),
    ("previous_flight_delay", _int), ("tail_cumulative_delay_today", _int),
    ("tail_flights_today", _int), ("turnaround_min", _int),
    # Cible
    ("DepDel15", _int),
)


def verifier_schema(df: DataFrame, attendu: StructType) -> DataFrame:
    """Renvoie df avec les colonnes dans l'ordre attendu, ou lève une erreur si le schéma diffère."""
    obtenu = {c.name: c.dataType for c in df.schema}
    voulu = {c.name: c.dataType for c in attendu}
    erreurs = [f"colonne manquante : {n}" for n in voulu if n not in obtenu]
    erreurs += [f"colonne inattendue : {n}" for n in obtenu if n not in voulu]
    erreurs += [f"{n} : {obtenu[n].simpleString()} au lieu de {t.simpleString()}"
                for n, t in voulu.items() if n in obtenu and obtenu[n] != t]
    if erreurs:
        raise ValueError("Schéma invalide : " + " ; ".join(erreurs))
    return df.select(*voulu)
