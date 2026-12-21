# Catalogue de métadonnées — SkyPulse

**Étape U** · Option B du cahier des charges (catalogue léger), complétée par des métadonnées écrites dans les tables Delta elles-mêmes.

Ce catalogue liste **chaque table du lakehouse** : où elle se trouve, qui en est responsable, ce qu'elle contient, d'où elle vient (lignage) et si elle contient des données personnelles. Le détail colonne par colonne est dans [data_dictionary.md](data_dictionary.md).

## Comment le catalogue est tenu à jour

| Élément | Où |
|---|---|
| Fiches des tables, lignage | ce document |
| Métadonnées dans chaque table Delta | `scripts/catalogue_delta.py` : `ALTER TABLE ... SET TBLPROPERTIES` (description, propriétaire, couche, script producteur, tables amont, données personnelles) |
| Relire les métadonnées d'une table | `SHOW TBLPROPERTIES delta.\`s3a://lakehouse/gold/kpi_daily\`` ou `DESCRIBE DETAIL ...` en Spark SQL |
| Colonnes et règles de calcul | [data_dictionary.md](data_dictionary.md) |
| Contrôles qualité | Great Expectations : `great_expectations/` (étape F) |
| Tables servies au dashboard | Postgres `gold` (copie de 8 tables Gold, étape Q) |

**Propriétaires** : le projet est réalisé par une seule personne (Anas Habachi), qui tient les trois rôles. La colonne « Propriétaire » garde la répartition du cahier des charges : **R1** ingestion, lakehouse et qualité ; **R2** features, KPI et ML ; **R3** orchestration, visualisation et gouvernance.

**Emplacements** : `LAKE_PATH` vaut `s3a://lakehouse` (MinIO, PC local) ou `data` (dossier local, PC de calcul). Les chemins ci-dessous sont relatifs à `LAKE_PATH`.

## Lignage

```mermaid
flowchart LR
    subgraph Sources
        BTS[(BTS On-Time<br/>Performance)]
        OSKY[(API OpenSky)]
        METEO[(API Open-Meteo)]
    end
    subgraph Bronze
        B1[bronze/bts<br/>Parquet brut]
        B2[bronze/opensky]
        B3[bronze/weather]
    end
    subgraph Silver
        S1[silver/bts_flights]
        S2[silver/opensky_states]
    end
    subgraph Gold
        G1[gold/features_ml]
        G2[gold/features_ml_meteo]
        G3[gold/ml_train<br/>ml_val · ml_test]
        K[gold/kpi_* × 6]
        P[gold/predictions_live]
        D[gold/drift_metrics]
    end
    BTS -->|ingest_bts.py| B1
    OSKY -->|ingest_opensky.py| KAFKA{{Kafka<br/>opensky-states}}
    KAFKA -->|Spark Streaming| B2
    METEO -->|fetch_weather.py| B3
    B1 -->|bronze_to_silver_bts.py<br/>+ Great Expectations| S1
    B2 -->|bronze_to_silver_opensky.py| S2
    S1 -->|silver_to_gold_features.py| G1
    G1 -->|join_weather.py| G2
    B3 --> G2
    G2 -->|prepare_ml_dataset.py| G3
    G3 -->|train_model_xgboost.py| MLF[(MLflow<br/>vols_delay_predictor)]
    S1 -->|silver_to_gold_kpi.py| K
    G2 -->|predict_upcoming_flights.py| P
    MLF --> P
    G2 --> D
    K -->|export_gold_to_postgres.py| PG[(Postgres gold)]
    P --> PG
    D --> PG
    PG --> SUP[Superset]
    S2 -.->|Prometheus| GRAF[Grafana]
```

*Figure — Lignage des données, des sources jusqu'aux dashboards. Les flèches portent le script qui produit la table.*

## Vue d'ensemble

| # | Table | Couche | Propriétaire | Format | Lignes | Colonnes | Données personnelles |
|---|---|---|---|---|---|---|---|
| 1 | `bronze/bts` | Bronze | R1 | Parquet (24 fichiers) | 13 926 960 | 51 | `Tail_Number` |
| 2 | `bronze/opensky` | Bronze | R1 | Delta | flux continu | 7 | `icao24`, `callsign` (dans le JSON) |
| 3 | `bronze/weather` | Bronze | R2 | Parquet | 50 aéroports × 2 ans × 24 h | 10 | non |
| 4 | `silver/bts_flights` | Silver | R1 | Delta | 13 891 322 | 53 | `Tail_Number` |
| 5 | `silver/opensky_states` | Silver | R1 | Delta | flux continu | 26 | `icao24`, `callsign` |
| 6 | `gold/features_ml` | Gold | R2 | Delta | 13 727 115 | 28 | `Tail_Number` (identifiant, pas une feature) |
| 7 | `gold/features_ml_meteo` | Gold | R2 | Delta | 13 727 115 | 42 | `Tail_Number` (identifiant) |
| 8 | `gold/ml_train`, `ml_val`, `ml_test` | Gold | R2 | Delta | 11 379 574 / 1 188 336 / 1 159 205 | features + `label` | non |
| 9 | `gold/kpi_carrier_monthly` | Gold | R2 | Delta + Postgres | 360 | 11 | non |
| 10 | `gold/kpi_airport_monthly` | Gold | R2 | Delta + Postgres | 8 091 | 15 | non |
| 11 | `gold/kpi_route_monthly` | Gold | R2 | Delta + Postgres | 137 228 | 12 | non |
| 12 | `gold/kpi_daily` | Gold | R2 | Delta + Postgres | 731 | 13 | non |
| 13 | `gold/kpi_weekday_hour` | Gold | R2 | Delta + Postgres | 50 412 | 14 | non |
| 14 | `gold/kpi_delay_causes` | Gold | R2 | Delta + Postgres | 1 800 | 9 | non |
| 15 | `gold/predictions_live` | Gold | R2 | Delta + Postgres | ~1 100 par lot horaire | 14 | `Tail_Number` |
| 16 | `gold/drift_metrics` | Gold | R2 | Delta + Postgres | 28 par lot | 6 | non |

## Fiches des tables

### 1. `bronze/bts`

| | |
|---|---|
| Description | Vols domestiques américains, données brutes du BTS (*Reporting Carrier On-Time Performance*), sans aucune transformation |
| Emplacement | `bronze/bts/ontime_AAAA_MM.parquet` (24 fichiers, ~364 Mo) |
| Propriétaire | R1 |
| Produite par | `scripts/ingest_bts.py` (téléchargement des ZIP mensuels du BTS, conversion en Parquet) |
| Lignage amont | site transtats.bts.gov |
| Fréquence | une fois par mois publié (tâche `telecharger_bts` du DAG quotidien) |
| Schéma | 51 colonnes : temps, compagnie, avion, origine, destination, départ, arrivée, annulations, durées, causes de retard |
| Rétention | conservée : source de vérité, permet de tout recalculer |
| Qualité | analyse dans `notebooks/data_exploration.ipynb` (valeurs manquantes toutes structurelles) |

### 2. `bronze/opensky`

| | |
|---|---|
| Description | Messages JSON bruts du topic Kafka `opensky-states`, avec leur position dans Kafka |
| Partitionnement | `ingest_date` |
| Propriétaire | R1 |
| Produite par | `spark_jobs/bronze_to_silver_opensky.py` (Spark Structured Streaming, lot toutes les 30 s) |
| Lignage amont | API OpenSky `/states/all` → `scripts/ingest_opensky.py` → Kafka |
| Schéma | `key`, `value`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `ingest_time`, `ingest_date` |
| Garanties | exactement une fois : checkpoint des offsets + écriture idempotente (`txnAppId`/`txnVersion`) |
| Rétention | 90 jours prévus (voir [rgpd.md](rgpd.md)) |

### 3. `bronze/weather`

| | |
|---|---|
| Description | Météo horaire (vent, rafales, précipitations, visibilité, température, code météo) des 50 aéroports les plus fréquentés |
| Propriétaire | R2 |
| Produite par | `scripts/fetch_weather.py` (API Open-Meteo, archives historiques) |
| Couverture | 79 % des départs et 79 % des arrivées 2023-2024 |

### 4. `silver/bts_flights`

| | |
|---|---|
| Description | Vols BTS nettoyés et typés : une ligne par vol |
| Partitionnement | `Year`, `Month` |
| Propriétaire | R1 |
| Produite par | `spark_jobs/bronze_to_silver_bts.py` (mode complet ou `--mois`) |
| Lignage amont | `bronze/bts` |
| Clé | `FlightDate`, `Reporting_Airline`, `Flight_Number_Reporting_Airline`, `Origin` |
| Transformations | dates et heures typées (gestion de `2400`, vols de nuit), causes vides → 0, colonnes `Weekend`, `TimeOfDay`, `IsHoliday` ; 35 638 lignes sans `Tail_Number` retirées (0,26 %) |
| Qualité | `scripts/validate_silver.py` : 12 règles Great Expectations, toutes validées (tâche `validate_silver_ge` du DAG) |

### 5. `silver/opensky_states`

| | |
|---|---|
| Description | Positions d'avions typées : une ligne par avion et par instantané OpenSky |
| Partitionnement | `snapshot_date` |
| Propriétaire | R1 |
| Produite par | `spark_jobs/bronze_to_silver_opensky.py` |
| Lignage amont | `bronze/opensky` |
| Transformations | JSON → colonnes, positions manquantes retirées, horodatages en `timestamp`, compagnie et numéro de vol déduits de l'indicatif, dédoublonnage sur (`icao24`, `snapshot_time`) |
| Supervision | Grafana « Pipeline Temps Réel » : avions suivis, lag, latence |

### 6. `gold/features_ml`

| | |
|---|---|
| Description | Une ligne par vol opéré, avec les features connues **1 h avant le départ prévu** et la cible `DepDel15` |
| Partitionnement | `Year` |
| Propriétaire | R2 |
| Produite par | `spark_jobs/silver_to_gold_features.py` (mode complet ou `--mois`) |
| Lignage amont | `silver/bts_flights` |
| Features | taux de retard sur 30 jours (compagnie, route, origine, destination), taux sur les 3 dernières heures, charge horaire de l'aéroport, effet cascade de l'avion (retard du vol précédent, retard cumulé du jour, nombre de vols, escale) |
| Règle | pas de fuite de données : chaque feature n'utilise que ce qui est connu à T − 1 h |

### 7. `gold/features_ml_meteo`

| | |
|---|---|
| Description | `features_ml` + 14 colonnes météo au départ et à l'arrivée (prévision à l'heure du vol) |
| Propriétaire | R2 |
| Produite par | `spark_jobs/join_weather.py` |
| Lignage amont | `gold/features_ml`, `bronze/weather` |

### 8. `gold/ml_train`, `gold/ml_val`, `gold/ml_test`

| | |
|---|---|
| Description | Jeux d'entraînement, de validation et de test, découpés dans l'ordre du temps |
| Propriétaire | R2 |
| Produite par | `spark_jobs/prepare_ml_dataset.py` |
| Lignage amont | `gold/features_ml_meteo` |
| Périodes | train 2023-01-02 → 2024-08-31 ; validation sept.-oct. 2024 ; test nov.-déc. 2024 |
| Utilisation | `train_model_baseline.py`, `train_model_gbt.py`, `train_model_xgboost.py` ; runs suivis dans MLflow |

### 9 à 14. Tables KPI `gold/kpi_*`

| | |
|---|---|
| Description | Indicateurs pré-agrégés pour le dashboard Superset : vols, vols opérés, retards, taux de retard, retard moyen, annulations |
| Propriétaire | R2 |
| Produites par | `spark_jobs/silver_to_gold_kpi.py` |
| Lignage amont | `silver/bts_flights` |
| Contrôle | les totaux (vols, annulations, retards) de 5 tables sont comparés à Silver à chaque exécution : le job échoue en cas d'écart |
| Diffusion | copiées dans Postgres (`gold`) par `spark_jobs/export_gold_to_postgres.py`, lues par Superset en lecture seule |

| Table | Grain |
|---|---|
| `kpi_carrier_monthly` | compagnie × mois |
| `kpi_airport_monthly` | aéroport de départ × mois (+ nom, ville, État, coordonnées ; `state_iso` ajouté dans Postgres) |
| `kpi_route_monthly` | origine × destination × mois |
| `kpi_daily` | jour (+ moyennes glissantes sur 7 jours) |
| `kpi_weekday_hour` | compagnie × mois × jour de semaine × heure de départ |
| `kpi_delay_causes` | compagnie × mois × cause de retard |

### 15. `gold/predictions_live`

| | |
|---|---|
| Description | Probabilité de retard des vols partant dans l'heure qui suit l'instant de prédiction |
| Partitionnement | `prediction_date` |
| Propriétaire | R2 |
| Produite par | `spark_jobs/predict_upcoming_flights.py` (tâche `predict_upcoming` du DAG) |
| Lignage amont | `gold/features_ml_meteo`, modèle MLflow `vols_delay_predictor@staging` |
| Particularité | les données BTS s'arrêtant fin 2024, le « temps réel » est simulé (paramètre `maintenant`) ; la colonne `actual_DepDel15` permet de comparer chaque prédiction à la réalité |

### 16. `gold/drift_metrics`

| | |
|---|---|
| Description | Dérive des features (PSI) sur les 7 jours précédant chaque lot de prédiction, par rapport à l'entraînement |
| Propriétaire | R2 |
| Produite par | `spark_jobs/predict_upcoming_flights.py` |
| Lignage amont | `gold/features_ml_meteo`, `gold/ml_train` |
| Lecture | PSI < 0,1 stable ; 0,1–0,25 à surveiller ; > 0,25 alerte (features rapides seulement) |

## Hors lakehouse

| Élément | Emplacement | Contenu |
|---|---|---|
| Topic Kafka `opensky-states` | conteneur `skypulse-kafka` | 3 partitions, clé `icao24`, messages gardés 7 jours |
| Registre de modèles | `mlflow/mlflow.db` + `mlflow/artifacts/` | modèle `vols_delay_predictor`, alias `staging` |
| Base `gold` (Postgres) | conteneur `skypulse-superset-db` | copie des 6 KPI, de `predictions_live` et de `drift_metrics` |
| Métriques temps réel | Prometheus (7 jours) | producer OpenSky, Spark Streaming, Kafka |
