# Dictionnaire de données — BTS On-Time Performance (couche Bronze)

**Projet SkyPulse — BigData vols** · Responsable : R1 (Ingestion, Lakehouse, Qualité) · Étape D

## Source

| Élément | Valeur |
|---|---|
| Fournisseur | Bureau of Transportation Statistics (BTS), US Department of Transportation |
| Jeu de données | *Reporting Carrier On-Time Performance* (1987-présent) |
| Période retenue | 1er janvier 2023 → 31 décembre 2024 (24 mois complets) |
| Volume | **13 926 960 vols**, **51 colonnes** |
| Granularité | 1 ligne = 1 vol domestique US opéré par une compagnie déclarante |
| Stockage Bronze | `data/bronze/bts/ontime_AAAA_MM.parquet` (24 fichiers, ~364 Mo) |
| Produit par | `scripts/ingest_bts.py` |
| Analyse détaillée | `notebooks/data_exploration.ipynb` |

**Conventions BTS à connaître :**
- Les **heures** (`CRSDepTime`, `DepTime`, `CRSArrTime`, `ArrTime`, `WheelsOff`, `WheelsOn`) sont des entiers au format `hhmm`, en **heure locale** de l'aéroport (`1430` = 14 h 30). La valeur `2400` désigne minuit.
- Les **retards** et **durées** sont exprimés en **minutes**. Un retard négatif signifie une avance.
- Les **indicateurs** (`Cancelled`, `Diverted`, `DepDel15`, `ArrDel15`) valent 0 ou 1.
- Le **% de manquants** est calculé sur les 13 926 960 lignes.

---

## 1. Temps

| Colonne | Type | % manquants | Description |
|---|---|---|---|
| Year | int64 | 0.00 | Année du vol (2023, 2024) |
| Quarter | int64 | 0.00 | Trimestre (1-4) |
| Month | int64 | 0.00 | Mois (1-12) |
| DayofMonth | int64 | 0.00 | Jour du mois (1-31) |
| DayOfWeek | int64 | 0.00 | Jour de la semaine (1 = lundi … 7 = dimanche) |
| FlightDate | timestamp[us] | 0.00 | Date du vol. Stockée en timestamp avec une heure toujours à 00:00 : à caster en `DateType` en Silver |

## 2. Compagnie et avion

| Colonne | Type | % manquants | Description |
|---|---|---|---|
| Reporting_Airline | large_string | 0.00 | Code IATA de la compagnie déclarante (15 valeurs : 9E, AA, AS, B6, DL, F9, G4, HA, MQ, NK, OH, OO, UA, WN, YX) |
| DOT_ID_Reporting_Airline | int64 | 0.00 | Identifiant numérique unique de la compagnie attribué par le DOT (ex. 20363 = 9E) |
| Tail_Number | large_string | 0.26 | Immatriculation de l'avion. Manque **uniquement pour des vols annulés**. Clé de l'effet cascade (rotation d'un même avion) |
| Flight_Number_Reporting_Airline | int64 | 0.00 | Numéro de vol commercial |

## 3. Origine

| Colonne | Type | % manquants | Description |
|---|---|---|---|
| OriginAirportID | int64 | 0.00 | Identifiant numérique stable de l'aéroport d'origine (ne change pas si le code IATA change) |
| Origin | large_string | 0.00 | Code IATA à 3 lettres de l'aéroport d'origine (355 valeurs, toutes conformes à `^[A-Z]{3}$`) |
| OriginCityName | large_string | 0.00 | Ville d'origine, au format « Ville, État » (ex. `Hartford, CT`) |
| OriginState | large_string | 0.00 | Code à 2 lettres de l'État d'origine (ex. `CT`) |
| OriginStateName | large_string | 0.00 | Nom complet de l'État d'origine (ex. `Connecticut`) |

## 4. Destination

| Colonne | Type | % manquants | Description |
|---|---|---|---|
| DestAirportID | int64 | 0.00 | Identifiant numérique stable de l'aéroport de destination |
| Dest | large_string | 0.00 | Code IATA à 3 lettres de l'aéroport de destination (355 valeurs) |
| DestCityName | large_string | 0.00 | Ville de destination, au format « Ville, État » |
| DestState | large_string | 0.00 | Code à 2 lettres de l'État de destination |
| DestStateName | large_string | 0.00 | Nom complet de l'État de destination |

## 5. Départ

| Colonne | Type | % manquants | Description |
|---|---|---|---|
| CRSDepTime | int64 | 0.00 | Heure de départ **prévue** (`hhmm`, heure locale). Contient au moins une valeur `2400` |
| DepTime | double | 1.27 | Heure de départ **réelle** (`hhmm`, heure locale). Vide si le vol est annulé. 1 459 valeurs `2400` |
| DepDelay | double | 1.27 | Retard au départ en minutes (réel − prévu, négatif = avance). Plage observée : -99 à 4 413. Vide **uniquement** pour des vols annulés |
| DepDel15 | int8 | 1.27 | **Cible ML principale** : 1 si `DepDelay` ≥ 15 min, sinon 0. 20,3 % de 1 |
| DepartureDelayGroups | double | 1.27 | Tranche de retard au départ par intervalles de 15 min (-2 = avance ≥ 15 min, 0 = 0-14 min, 1 = 15-29 min … 12 = ≥ 180 min) |
| DepTimeBlk | large_string | 0.00 | Créneau horaire du départ prévu (19 valeurs : `0001-0559`, `0600-0659`, … `2300-2359`) |
| TaxiOut | double | 1.31 | Temps de roulage entre la porte et le décollage (minutes) |
| WheelsOff | double | 1.31 | Heure de décollage (`hhmm`, heure locale) |

## 6. Arrivée

| Colonne | Type | % manquants | Description |
|---|---|---|---|
| WheelsOn | double | 1.35 | Heure d'atterrissage (`hhmm`, heure locale) |
| TaxiIn | double | 1.35 | Temps de roulage entre l'atterrissage et la porte (minutes) |
| CRSArrTime | int64 | 0.00 | Heure d'arrivée **prévue** (`hhmm`, heure locale) |
| ArrTime | double | 1.35 | Heure d'arrivée **réelle** (`hhmm`, heure locale) |
| ArrDelay | double | 1.57 | Retard à l'arrivée en minutes (plage observée : -126 à 4 405). Vide pour les vols annulés **et déroutés** |
| ArrDel15 | int8 | 1.57 | 1 si `ArrDelay` ≥ 15 min, sinon 0 |
| ArrivalDelayGroups | double | 1.57 | Tranche de retard à l'arrivée par intervalles de 15 min (même codage que `DepartureDelayGroups`) |
| ArrTimeBlk | large_string | 0.00 | Créneau horaire de l'arrivée prévue |

## 7. Annulations et déroutements

| Colonne | Type | % manquants | Description |
|---|---|---|---|
| Cancelled | int8 | 0.00 | 1 si le vol a été annulé (1,32 %, soit 184 258 vols) |
| CancellationCode | large_string | 98.68 | Motif d'annulation, renseigné **uniquement** pour les annulés : `A` = compagnie (56 262), `B` = météo (101 528), `C` = système national NAS (26 252), `D` = sécurité (216) |
| Diverted | int8 | 0.00 | 1 si le vol a été dérouté vers un autre aéroport (34 051 vols) |
| DivAirportLandings | int64 | 0.00 | Nombre d'atterrissages de déroutement (0 à 3). La valeur `9` (1 253 vols) est un code spécial BTS, à interpréter avec la documentation officielle avant tout usage |

## 8. Durées et distance

| Colonne | Type | % manquants | Description |
|---|---|---|---|
| CRSElapsedTime | double | 0.00 | Durée de vol **prévue**, porte à porte (minutes). Contient des valeurs négatives anormales (minimum -272) : à filtrer ou ignorer |
| ActualElapsedTime | double | 1.57 | Durée de vol **réelle**, porte à porte (minutes) |
| AirTime | double | 1.57 | Temps en vol, du décollage à l'atterrissage (minutes, maximum 724) |
| Flights | double | 0.00 | Nombre de vols représentés par la ligne. Vaut **toujours 1** : colonne sans information, supprimable |
| Distance | double | 0.00 | Distance entre les deux aéroports (miles, de 11 à 5 095) |
| DistanceGroup | int64 | 0.00 | Tranche de distance par intervalles de 250 miles (1 à 11) |

## 9. Causes de retard

Ces 5 colonnes ne sont renseignées **que pour les vols arrivés avec 15 min de retard ou plus** (`ArrDel15 = 1`). Les 79,63 % de valeurs vides sont donc **normaux** : pour un vol à l'heure, le retard par cause vaut 0. Valeurs en minutes ; leur somme est égale au retard à l'arrivée.

| Colonne | Type | % manquants | Description |
|---|---|---|---|
| CarrierDelay | double | 79.63 | Retard imputable à la compagnie (maintenance, équipage, bagages, carburant…) |
| WeatherDelay | double | 79.63 | Retard dû à une météo extrême |
| NASDelay | double | 79.63 | Retard dû au système national d'aviation (contrôle aérien, trafic, météo non extrême) |
| SecurityDelay | double | 79.63 | Retard dû à la sécurité (évacuation, file de contrôle…) |
| LateAircraftDelay | double | 79.63 | Retard dû à l'arrivée tardive du même avion sur son vol précédent : **mesure directe de l'effet cascade** |

---

## Valeurs manquantes : structurelles, pas accidentelles

Une valeur manquante peut être **accidentelle** (la donnée existait mais a été perdue) ou **structurelle** (la donnée ne peut pas exister dans ce cas). Dans le Bronze BTS, toutes les valeurs manquantes analysées sont **structurelles**. Elles ont été vérifiées dans le notebook, section 6.1 :

| Colonne(s) | % vides | Pourquoi c'est vide | Preuve |
|---|---|---|---|
| `DepTime`, `DepDelay`, `TaxiOut`, `WheelsOff`… | 1,27-1,31 % | Vol annulé avant le départ | 177 499 `DepDelay` vides, tous des vols annulés |
| `ArrTime`, `ArrDelay`, `AirTime`… | 1,35-1,57 % | Vol annulé ou dérouté (jamais arrivé à destination) | Vides uniquement pour `Cancelled = 1` ou `Diverted = 1` |
| `CancellationCode` | 98,68 % | Un vol non annulé n'a pas de motif d'annulation | 184 258 codes renseignés = 184 258 vols annulés |
| 5 causes de retard | 79,63 % | La BTS ne demande la cause que si le vol arrive avec ≥ 15 min de retard | Remplies uniquement si `ArrDel15 = 1` (2 836 662 vols sur 2 836 665 : seuls **3 vols** en retard n'ont pas de cause déclarée), et leur somme est égale à `ArrDelay` |
| `Tail_Number` | 0,26 % | Vol annulé avant qu'un avion lui soit attribué | Vide uniquement pour des vols annulés |

**Conséquence :** on ne supprime pas de lignes et on n'impute pas de valeurs inventées. Chaque cas reçoit son traitement : causes de retard vides → `0`, `CancellationCode` laissé vide, vols annulés exclus du jeu ML.

---

## Constats et règles pour les étapes suivantes

| # | Constat | Règle à appliquer | Étape |
|---|---|---|---|
| 1 | Les valeurs manquantes sont **structurelles** (annulés, déroutés, vols à l'heure), il n'y a pas de données corrompues | Ne pas imputer : filtrer selon le cas d'usage | E, H |
| 2 | `DepDelay` manquant ⇒ vol annulé (177 499 sur 177 499). L'inverse est faux : 6 759 vols annulés ont un `DepDelay`, car ils ont quitté la porte avant d'être annulés | Exclure **tous** les `Cancelled = 1` du jeu ML, sans se fier à `DepDelay` | H |
| 3 | `Tail_Number` manque seulement pour des annulés | La suppression prévue en Silver (sans `Tail_Number`) ne retire que 0,26 % des lignes, toutes annulées | E |
| 4 | `CRSDepTime` / `DepTime` peuvent valoir `2400` | Convertir `2400` en 00:00 du jour suivant avant de construire le timestamp | E |
| 5 | Les heures sont **locales** à chaque aéroport | Ne pas comparer directement des heures de deux aéroports différents (fuseaux horaires) | E, H |
| 6 | `FlightDate` est un timestamp à 00:00 | Caster en `DateType` | E |
| 7 | 230 vols ont `DepDelay` > 2 000 min (valeurs réelles) | Expectation GE `DepDelay ∈ [-100, 2000]` avec `mostly = 0.9999`, ou borne relevée à 4 500 | F |
| 8 | `Origin` / `Dest` respectent toujours `^[A-Z]{3}$` | Expectation regex GE applicable telle quelle | F |
| 9 | `Flights` vaut toujours 1 | Colonne supprimable en Silver | E |
| 10 | `CRSElapsedTime` contient des valeurs négatives | Ne pas l'utiliser comme feature sans nettoyage | H |
| 11 | Cible `DepDel15` : 20,3 % de positifs | Métriques AUC / F1, rééquilibrage `classWeight` | K, L |
| 12 | Le taux de retard monte de 7,7 % (5 h) à 31,8 % (20 h) | Features d'effet cascade par `Tail_Number` | H |

## Table Silver `bts_flights` (étape E)

| Élément | Valeur |
|---|---|
| Emplacement | `s3a://lakehouse/silver/bts_flights` (Delta Lake), partitionnée par `Year` et `Month` |
| Produite par | `spark_jobs/bronze_to_silver_bts.py` |
| Volume | **13 891 322 vols**, **53 colonnes** |
| Lignes supprimées | 35 638 (0,26 %), toutes sans `Tail_Number`. Aucun doublon, aucun vol hors période |
| Clé | `FlightDate`, `Flight_Number_Reporting_Airline`, `Reporting_Airline`, `Origin` |
| Contrôle qualité | `scripts/validate_silver.py` : 12 règles Great Expectations, toutes validées. Rapport dans `great_expectations/uncommitted/data_docs/` |

**Ce qui change par rapport au Bronze :**

| Colonne | Changement |
|---|---|
| `FlightDate` | Type `date` |
| `CRSDepTime`, `CRSArrTime` | `timestamp` (date + heure), au lieu de `hhmm`. L'arrivée tient compte des vols de nuit et des fuseaux horaires |
| Retards, durées, indicateurs, distance | `int` |
| 5 causes de retard | Vide remplacé par `0` |
| `Flights` | Supprimée |
| `Weekend` | **Nouvelle**, booléen : samedi ou dimanche |
| `TimeOfDay` | **Nouvelle**, selon l'heure de départ prévue : `Morning` (5 h-11 h 59), `Afternoon` (12 h-16 h 59), `Evening` (17 h-20 h 59), `Night` (21 h-4 h 59) |
| `IsHoliday` | **Nouvelle**, booléen : jour férié fédéral américain (date réelle ou observée) |

**À savoir pour utiliser la table :**
- Les heures restent **locales à chaque aéroport**. Ne pas calculer `CRSArrTime - CRSDepTime` pour obtenir une durée : utiliser `CRSElapsedTime`.
- Lire la table avec `build_spark()` de `spark_jobs/common.py`, qui fixe le fuseau de Spark à UTC. Avec un autre fuseau, les heures affichées seraient décalées.
- `DepTime`, `ArrTime`, `WheelsOff` et `WheelsOn` restent des entiers `hhmm`.
- Les vols annulés sont conservés (148 620) pour les KPI. Les exclure pour le ML avec `Cancelled = 0`.

---

## Table Gold `features_ml` (étape H)

| Élément | Valeur |
|---|---|
| Emplacement | `gold/features_ml` (Delta Lake), partitionnée par `Year` |
| Produite par | `spark_jobs/silver_to_gold_features.py` |
| Volume | **13 727 115 vols**, **28 colonnes**, aucune valeur vide dans les features |
| Cible | `DepDel15` (20,6 % de retards) |
| Vols retirés | Annulés, vols du 2023-01-01 (aucun historique), durées prévues négatives ou vides |

**Règle contre la fuite de données :** la prédiction se fait à T = **1 h avant le départ prévu**. Chaque feature n'utilise que ce qui est connu à T. Les heures sont converties en UTC pour comparer les aéroports.

| Feature | Description |
|---|---|
| `carrier_delay_rate_30d`, `route_delay_rate_30d`, `origin_delay_rate_30d`, `dest_delay_rate_30d` | Taux de retard sur les 30 jours **précédents** (jour même exclu). Lissé vers le taux global quand il y a peu de vols |
| `origin_delay_rate_3h`, `carrier_delay_rate_3h` | Taux de retard récent à l'aéroport / de la compagnie : vols prévus entre 3 h et 15 min avant T |
| `origin_hourly_load` | Nombre de vols prévus au départ du même aéroport, à ± 1 h |
| `previous_flight_delay` | Retard du vol précédent du même avion, tel que connu à T (de -60 à 360 min). `0` si aucun vol dans les 24 h |
| `tail_cumulative_delay_today` | Somme des retards connus de l'avion depuis le début de la journée (max. 720 min) |
| `tail_flights_today` | Nombre de vols déjà programmés pour l'avion ce jour-là, hors annulés (max. 12) |
| `turnaround_min` | Escale prévue entre l'arrivée du vol précédent et ce départ (de -60 à 1 440 min) |
| `dep_minute_of_day` | Heure de départ prévue, en minutes depuis minuit |

Les autres colonnes viennent de Silver. `FlightDate`, `CRSDepTime`, `Tail_Number` et `Flight_Number_Reporting_Airline` servent à identifier le vol et ne sont pas données au modèle.

**Jeux de données ML (étape K)**, découpés dans l'ordre du temps :

| Table | Période | Vols | Retards |
|---|---|---|---|
| `gold/ml_train` | 2023-01-02 → 2024-08-31 | 11 379 574 | 21,5 % |
| `gold/ml_val` | 2024-09-01 → 2024-10-31 | 1 188 336 | 14,3 % |
| `gold/ml_test` | 2024-11-01 → 2024-12-31 | 1 159 205 | 18,1 % |

## Tables Gold KPI (étape I)

Produites par `spark_jobs/silver_to_gold_kpi.py` pour le dashboard Superset. Elles sont testées en SQL dans `notebooks/sql_tests.ipynb`, et leurs totaux sont égaux à ceux de Silver.

Indicateurs communs : `vols` (programmés, annulés compris), `vols_operes` (non annulés), `vols_retard` (vols opérés avec `DepDel15 = 1`), `taux_retard` (`vols_retard / vols_operes`), `retard_moyen_min` (retard moyen au départ des vols opérés, avances comptées 0), `annulations`, `taux_annulation`.

| Table | Grain | Lignes | Colonnes en plus |
|---|---|---|---|
| `kpi_carrier_monthly` | compagnie × mois | 360 | `carrier_name` |
| `kpi_airport_monthly` | aéroport de départ × mois | 8 091 | `airport_name`, `city`, `state`, `latitude`, `longitude` (pour la carte) ; dans Postgres, `state_iso` (ex. `US-CA`) ajouté par l'export |
| `kpi_route_monthly` | origine × destination × mois | 137 228 | `route` (ex. `DFW-SFO`) |
| `kpi_daily` | jour | 731 | `DayOfWeek`, `taux_retard_7j` et `vols_7j` (moyennes sur 7 jours glissants) |
| `kpi_weekday_hour` | compagnie × mois × jour de semaine × heure de départ prévue | 50 412 | `DayOfWeek`, `jour_semaine` (ex. `1-Lundi`), `heure_depart` (0-23, heure locale de l'aéroport), `carrier_name` (pour la heatmap de l'étape R) |
| `kpi_delay_causes` | compagnie × mois × cause | 1 800 | `vols_retard_arrivee`, `cause_code`, `cause`, `minutes`, `part` (part des minutes de la compagnie ce mois-là) |

Pour regrouper plusieurs lignes, il faut recalculer le taux à partir des sommes (`sum(vols_retard) / sum(vols_operes)`), pas faire la moyenne des taux : une moyenne donnerait le même poids à un petit et à un gros mois.

## Tables Gold de prédiction (étape N)

Le script `spark_jobs/predict_upcoming_flights.py` utilise le modèle `vols_delay_predictor@staging` du registre MLflow. Il prédit les vols qui partent dans l'heure suivant `--maintenant`. Relancé à la même heure, il remplace le lot sans créer de doublon.

**`gold/predictions_live`** (partitionnée par `prediction_date`) : une ligne par vol prédit.

| Colonne | Description |
|---|---|
| `flight_id` | `FlightDate_Compagnie_NuméroVol_Origine` |
| `prediction_time`, `prediction_date` | Heure UTC du lot de prédiction |
| `FlightDate`, `CRSDepTime`, `Reporting_Airline`, `Flight_Number_Reporting_Airline`, `Tail_Number`, `Origin`, `Dest` | Identification du vol (heure locale de l'aéroport) |
| `predicted_delay_proba` | Probabilité de retard ≥ 15 min donnée par le modèle |
| `predicted_label` | 1 si la probabilité atteint le seuil choisi sur la validation (0,61) |
| `actual_DepDel15` | Retard réel, pour suivre la performance en continu |
| `model_version` | Version du modèle dans le registre |

**`gold/drift_metrics`** (partitionnée par `prediction_date`) : PSI de chaque feature sur les vols des 7 jours précédents, comparé à l'entraînement.

| Colonne | Description |
|---|---|
| `prediction_time`, `prediction_date` | Lot concerné |
| `feature` | Nom de la feature |
| `type` | `rapide`, ou `lente` pour les taux sur 30 jours et la température : presque constants sur une semaine, leur PSI dépasse 0,25 même sur une semaine d'entraînement, donc ils n'ont pas d'alerte |
| `psi` | < 0,1 stable, 0,1–0,25 à surveiller, > 0,25 dérive importante |
| `alerte` | PSI > 0,25 sur une feature rapide |

Les variables de calendrier (heure, jour, mois, week-end, férié) ne sont pas suivies, car leur distribution change par construction.

---

**Écart avec le cahier des charges :** le cahier annonce 45 colonnes, mais le Bronze en contient **51**. Les 6 colonnes en plus sont conservées en Bronze, où les données restent brutes. Le choix des colonnes retenues se fera en Silver (étape E).

---

## Flux temps réel OpenSky (étape G)

Chaîne : `scripts/ingest_opensky.py` (API REST OpenSky `/states/all`, toutes les 90 s sur les États-Unis) → topic Kafka `opensky-states` (3 partitions, clé = `icao24`, messages gardés 7 jours) → `spark_jobs/bronze_to_silver_opensky.py` (Spark Structured Streaming, un lot toutes les 30 s).

**`bronze/opensky`** (partitionnée par `ingest_date`) : le message brut, sans aucune transformation.

| Colonne | Description |
|---|---|
| `key` | `icao24` de l'avion (clé Kafka) |
| `value` | Message JSON envoyé par le producer |
| `kafka_partition`, `kafka_offset` | Position du message dans Kafka (unique : sert à vérifier l'absence de doublon) |
| `kafka_timestamp`, `ingest_time`, `ingest_date` | Heure d'arrivée dans Kafka, puis de l'écriture dans Bronze |

**`silver/opensky_states`** (partitionnée par `snapshot_date`) : une ligne par avion et par instantané OpenSky, sans position manquante.

| Colonne | Description |
|---|---|
| `icao24` | Identifiant unique de l'avion (adresse du transpondeur) |
| `callsign` | Indicatif radio, ex. `SWA2209` |
| `airline_icao`, `Reporting_Airline`, `flight_number` | Compagnie (code OACI à 3 lettres, puis code IATA des 15 compagnies BTS) et numéro de vol, déduits de l'indicatif. Vide pour les avions privés (indicatif = immatriculation, ex. `N23675`) |
| `origin_country` | Pays d'immatriculation |
| `latitude`, `longitude` | Position (degrés) |
| `baro_altitude_m`, `geo_altitude_m` | Altitude barométrique et géométrique (m) |
| `on_ground` | Avion au sol |
| `velocity_ms`, `true_track`, `vertical_rate_ms` | Vitesse sol (m/s), cap (degrés), vitesse verticale (m/s) |
| `squawk`, `spi`, `position_source`, `category` | Code transpondeur, signal spécial, source de la position (0 = ADS-B), catégorie d'appareil |
| `position_time`, `last_contact` | Dernière position reçue, dernier message reçu (UTC) |
| `snapshot_time`, `snapshot_date` | Instant de l'état renvoyé par OpenSky (UTC) |
| `ingested_at` | Réception par le producer |
| `kafka_partition`, `kafka_offset` | Lien vers le message Bronze |

`Reporting_Airline` et `flight_number` permettront de relier un avion en vol à un vol BTS et à sa prédiction : c'est la réconciliation des voies batch et temps réel de l'architecture Lambda.
