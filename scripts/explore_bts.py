"""
Petite exploration des données BTS fraichement téléchargées.
Verifie que les Parquet sont lisibles et donne une vue rapide.
"""
import pandas as pd
from pathlib import Path

BRONZE = Path("./data/bronze/bts")

# 1. Liste des fichiers
files = sorted(BRONZE.glob("*.parquet"))
print(f"=== {len(files)} fichiers Parquet trouves ===\n")

# 2. Lire un fichier pour voir les colonnes et un echantillon
sample = pd.read_parquet(files[0])
print(f"Fichier test : {files[0].name}")
print(f"Lignes : {len(sample):,}")
print(f"Colonnes ({len(sample.columns)}) : {list(sample.columns)}\n")

# 3. Apercu
print("=== Apercu des 3 premieres lignes (colonnes cles) ===")
cols_cles = ["FlightDate", "Reporting_Airline", "Origin", "Dest",
             "CRSDepTime", "DepDelay", "DepDel15", "Cancelled", "Distance"]
print(sample[cols_cles].head(3).to_string())
print()

# 4. Charger TOUS les fichiers et faire des stats globales
print("=== Chargement de tous les mois... ===")
df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
print(f"Total : {len(df):,} vols\n")

# 5. Stats globales
print("=== Statistiques cles ===")
print(f"Periode couverte : {df['FlightDate'].min().date()} -> {df['FlightDate'].max().date()}")
print(f"Nombre de compagnies : {df['Reporting_Airline'].nunique()}")
print(f"Nombre d'aeroports (origine) : {df['Origin'].nunique()}")
print(f"Taux de vols annules : {df['Cancelled'].mean() * 100:.2f} %")
print(f"Taux de vols avec retard > 15 min : {df['DepDel15'].mean() * 100:.2f} %")
print(f"Retard moyen au depart (vols non annules) : {df.loc[df['Cancelled'] == 0, 'DepDelay'].mean():.1f} min\n")

# 6. Top 10 compagnies par volume
print("=== Top 10 compagnies par nombre de vols ===")
print(df['Reporting_Airline'].value_counts().head(10).to_string())
print()

# 7. Top 5 aeroports de depart
print("=== Top 5 aeroports de depart ===")
print(df['Origin'].value_counts().head(5).to_string())