---
title: "SkyPulse — Suivi des vols en temps réel et prédiction des retards"
subtitle: "Rapport technique · Projet Processus décisionnel BigData · EMSI"
author: "Anas Habachi"
date: "Décembre 2026"
---

# SkyPulse — Suivi des vols en temps réel et prédiction des retards

**Rapport technique** · Projet *Processus décisionnel BigData* · EMSI · Décembre 2026

**Auteur :** Anas Habachi. Le projet était prévu pour un trinôme : R1 ingestion et lakehouse, R2 machine learning, R3 orchestration et visualisation. Il a été réalisé seul, et les trois parties sont donc traitées ici.

**Dépôt :** https://github.com/Anas-7bx/skypulse

---

## Sommaire

1. Introduction et problématique
2. Architecture et justification Lambda
3. Choix techniques et stack
4. Pipeline d'ingestion batch et stream
5. Couche Silver et qualité des données
6. Couche Gold et feature engineering
7. Modèles ML, métriques, importance des variables
8. Orchestration Airflow et monitoring
9. Visualisation Superset et Grafana
10. Gouvernance et RGPD
11. Limites et améliorations possibles
12. Conclusion

Annexe : reproduire les résultats

---

## 1. Introduction et problématique

### 1.1 Contexte

Le transport aérien américain opère environ **19 000 vols commerciaux par jour**. En 2023-2024, **un vol sur cinq** est parti avec au moins 15 minutes de retard. Ce chiffre (20,3 %) a été mesuré sur nos propres données. Un retard ne reste pas isolé. Un avion arrivé en retard repart en retard, et l'équipage et les passagers en correspondance le subissent aussi : c'est l'**effet cascade**. Pour une compagnie ou un aéroport, savoir à l'avance quels vols vont partir en retard permet d'agir avant la propagation : réaffecter un avion, prévenir les passagers, renforcer une équipe au sol.

Deux sources publiques permettent d'étudier ce problème :

- **BTS On-Time Performance** (*Bureau of Transportation Statistics*, ministère américain des Transports). C'est l'historique officiel de chaque vol domestique : horaires prévus et réels, retards, causes, annulations. Nous avons retenu 24 mois (2023-2024), soit **13 926 960 vols et 51 colonnes**.
- **OpenSky Network**. Cette API donne la position en direct des avions captés par un réseau de récepteurs ADS-B. Une requête sur les États-Unis renvoie **2 000 à 2 300 avions**.

### 1.2 Problématique

> **Quels vols vont partir en retard, et pourquoi ?**

La question se décompose en trois besoins :

1. **Décrire** : taux de retard par compagnie, aéroport, route, jour et heure, ainsi que les causes déclarées. C'est le rôle du dashboard métier.
2. **Prédire** : estimer, **une heure avant le départ prévu**, la probabilité qu'un vol ait au moins 15 minutes de retard (cible BTS `DepDel15`). Le délai d'une heure est imposé pour que la prédiction soit utilisable, et il interdit d'utiliser des informations qu'on n'aurait pas à ce moment-là.
3. **Suivre en direct** : ingérer en continu les positions OpenSky et superviser ce flux (débit, latence, erreurs).

### 1.3 Objectifs et résultats obtenus

| Objectif | Résultat |
|---|---|
| Lakehouse en médaillon Bronze → Silver → Gold | Delta Lake sur MinIO, 17 tables cataloguées |
| Contrôle qualité automatisé | 12 règles Great Expectations, toutes validées sur 13,9 M de lignes |
| Modèle de prédiction (AUC-ROC ≥ 0,75 visé) | XGBoost + météo : **AUC-ROC 0,840** et F1 0,615 sur le test |
| Flux temps réel | OpenSky → Kafka → Spark Structured Streaming, latence d'environ **30 s** |
| Orchestration | Airflow : pipeline quotidien (10 tâches), réentraînement hebdomadaire, maintenance RGPD |
| Visualisation | Superset (9 graphiques) et Grafana (11 panneaux, 2 alertes) |
| Gouvernance | Catalogue, lignage, RGPD (pseudonymisation, durées de conservation), RBAC 3 rôles |

---

## 2. Architecture et justification Lambda

### 2.1 Pourquoi une architecture Lambda

Les deux sources n'ont ni le même rythme ni le même usage :

- **BTS** publie l'historique **une fois par mois**, avec environ deux mois de décalage. Le volume est gros (13,9 M de lignes) mais stable. Il exige des calculs lourds et **exacts** : agrégats sur deux ans, features sur 30 jours glissants, entraînement d'un modèle.
- **OpenSky** produit un **flux continu**, un instantané toutes les 90 secondes. Chaque message est petit et doit être traité **vite**, sans recalculer tout l'historique.

L'architecture **Lambda** sépare ces deux besoins en deux couches qui alimentent le même lakehouse :

- la **couche batch** retraite périodiquement l'historique complet. Elle est exacte et peut être rejouée ;
- la **couche temps réel** (*speed layer*) traite chaque message à son arrivée. Elle est rapide mais ne voit que les données récentes ;
- la **couche de service** expose les résultats : Postgres pour Superset, Prometheus pour Grafana.

L'alternative **Kappa** fait passer tout le traitement par un seul flux. Elle aurait obligé à rejouer 13,9 M de vols historiques dans Kafka, alors que cette source arrive déjà sous forme de fichiers mensuels. Lambda est ici le choix naturel : chaque source garde son mode de traitement le plus simple.

![Architecture Lambda de SkyPulse](images/architecture_lambda.png)

*Figure 1 — Architecture Lambda de SkyPulse. En bas, la couche batch orchestrée par Airflow. En haut, la couche temps réel Kafka → Spark Structured Streaming. Les deux écrivent dans le même lakehouse Delta Lake.*

### 2.2 Le lakehouse en médaillon

Les données traversent trois couches, toutes au format **Delta Lake** sur un stockage objet compatible S3 (**MinIO**) :

| Couche | Rôle | Exemple |
|---|---|---|
| **Bronze** | Données brutes, telles que reçues, jamais modifiées | `bronze/bts` (24 fichiers Parquet), `bronze/opensky` (messages Kafka bruts) |
| **Silver** | Données nettoyées, typées, dédoublonnées, contrôlées | `silver/bts_flights` (13 891 322 vols), `silver/opensky_states` |
| **Gold** | Données prêtes à l'usage : KPI, features ML, prédictions | `gold/kpi_*` (6 tables), `gold/features_ml_meteo`, `gold/predictions_live` |

Garder le Bronze brut permet de **rejouer** toute la chaîne après un bug dans une transformation, sans retélécharger les sources. Delta Lake apporte ce que Parquet seul n'offre pas : des écritures **atomiques** (un job qui plante ne laisse pas une table à moitié écrite), le *time travel* (relire une version passée), les `MERGE`/`DELETE` (indispensables pour le droit à l'effacement, section 10) et l'évolution de schéma.

![Lignage des données](images/lignage_donnees.png)

*Figure 2 — Lignage complet : de chaque source jusqu'aux tables Gold et aux outils de restitution. Chaque flèche porte le nom du script qui produit la table suivante.*

### 2.3 Répartition des calculs sur deux machines

Le PC de développement n'a que **8 Go de RAM**, et Docker en consomme jusqu'à 4. Les traitements Spark sur 13,9 M de lignes et l'entraînement des modèles ont donc été déportés sur un second PC (32 Go de RAM, 24 threads, GPU RTX 4060), joint par un réseau privé Tailscale et piloté en **SSH par Airflow**.

Une variable Airflow, `mode_execution`, choisit où tourne chaque tâche : `bureau` (PC de calcul) ou `local` (PC de développement, plus lent). Le même code tourne aux deux endroits. Avant chaque exécution, Airflow recopie le code sur le PC de calcul, puis rapatrie les tables Gold produites vers MinIO.

---

## 3. Choix techniques et stack

| Rôle | Outil | Version | Pourquoi ce choix |
|---|---|---|---|
| Calcul distribué | Apache Spark (PySpark) | 3.5.3 | Standard du traitement BigData : même API en batch et en streaming, MLlib intégré |
| Format de table | Delta Lake | 3.2.0 | Transactions ACID, `DELETE`/`MERGE`, time travel, compatible Spark 3.5 |
| Stockage objet | MinIO | 2026-08 | API S3 identique au cloud, s'exécute en local dans Docker |
| Flux temps réel | Apache Kafka (KRaft) | 3.9.0 | Découple producteur et consommateur, rejouable (7 jours de rétention), sans ZooKeeper |
| Qualité | Great Expectations | 1.25 | Règles déclaratives, rapport HTML lisible par un non-développeur |
| ML | XGBoost, Spark MLlib | 3.2 · 3.5.3 | MLlib pour les références (LR, RF, GBT), XGBoost pour la performance et le GPU |
| Suivi ML | MLflow | 3.18 | Historique des essais, registre de modèles avec alias `staging` |
| Orchestration | Apache Airflow | 3.4.1 | DAG en Python, reprise sur erreur, historique et journaux par tâche |
| Dashboard métier | Apache Superset + PostgreSQL 16 | 6.1.0 | Open source, SQL Lab, rôles, carte et heatmap intégrées |
| Supervision | Prometheus, Grafana, kafka-exporter | 3.17 · 13.3 · 1.12 | Standard de la supervision de séries temporelles, alertes |
| Conteneurs | Docker Compose | — | Toute l'infrastructure se lance avec une seule commande |

**Choix notables :**

- **Spark en mode local** (un seul nœud). Il n'y a pas de cluster à disposition. Le code est pourtant identique à celui d'un cluster : seul `master` change.
- **Kafka en mode KRaft**. Depuis Kafka 3.x, ZooKeeper n'est plus nécessaire, ce qui économise un conteneur et de la mémoire.
- **Toutes les versions d'images Docker sont épinglées** (pas de `latest`), pour que le projet reste reproductible.
- **Postgres entre Gold et Superset**. Superset ne lit pas Delta Lake directement. Les tables Gold du dashboard sont donc exportées vers Postgres à la fin du pipeline quotidien. Les requêtes du dashboard y répondent en quelques millisecondes.

---

## 4. Pipeline d'ingestion batch et stream

### 4.1 Ingestion batch : BTS

`scripts/ingest_bts.py` télécharge les 24 fichiers mensuels (ZIP de CSV) depuis le site du BTS. Il les convertit en **Parquet** (364 Mo au lieu de plusieurs Go en CSV) et les dépose dans `bronze/bts`. Le script est **idempotent** : un mois déjà présent n'est pas retéléchargé. Le DAG quotidien peut donc l'appeler sans risque. Les colonnes sont gardées **telles quelles** (51 colonnes, alors que le cahier des charges en annonçait 45), conformément au principe du Bronze.

L'exploration (`notebooks/data_exploration.ipynb`) a produit le dictionnaire de données (`docs/data_dictionary.md`) et douze constats qui guident les étapes suivantes. Les principaux :

- toutes les valeurs manquantes sont **structurelles**, pas accidentelles : un vol annulé n'a pas d'heure de départ réelle, et un vol à l'heure n'a pas de cause de retard. On n'impute donc rien d'inventé ;
- les heures sont au format `hhmm`, **en heure locale** de chaque aéroport, et `2400` désigne minuit ;
- 230 vols réels dépassent 2 000 minutes de retard : ce sont de vraies valeurs, pas des erreurs ;
- le taux de retard monte de **7,7 % à 5 h à 31,8 % à 20 h**. C'est le premier indice de l'effet cascade, qui a orienté tout le feature engineering.

### 4.2 Ingestion temps réel : OpenSky → Kafka → Spark

**Producteur** (`scripts/ingest_opensky.py`). Toutes les 90 secondes, il interroge l'API REST OpenSky (`/states/all`) sur un rectangle couvrant les États-Unis continentaux. L'authentification se fait par **OAuth2** (client API, jeton renouvelé automatiquement), et les identifiants restent dans `.env`. Chaque avion devient un message JSON envoyé dans le topic Kafka **`opensky-states`** (3 partitions, clé = `icao24`, l'identifiant de l'avion). Utiliser `icao24` comme clé garantit que tous les messages d'un même avion vont dans la même partition, et donc restent dans l'ordre.

L'intervalle de 90 s n'est pas arbitraire. La zone USA coûte **4 crédits par appel**, sur un quota de 4 000 crédits par jour, soit 1 000 appels par jour, un toutes les 86 s. Le producteur gère les erreurs : jeton expiré (401), quota épuisé (429, avec attente du délai indiqué par l'API), panne réseau. Chaque cas est compté dans une métrique Prometheus.

**Consommateur** (`spark_jobs/bronze_to_silver_opensky.py`). Ce job **Spark Structured Streaming** lit le topic par micro-lots de 30 secondes et écrit dans deux tables :

1. `bronze/opensky` : le message brut, avec sa position Kafka (partition, offset). Le couple partition/offset est unique, ce qui permet de vérifier qu'aucun message n'est perdu ou dupliqué ;
2. `silver/opensky_states` : le JSON décodé en 26 colonnes typées (position, altitude, vitesse, cap, au sol ou en vol…). La compagnie et le numéro de vol sont déduits de l'indicatif radio (`SWA2209` → Southwest, vol 2209). Les lignes sans position sont retirées, et les doublons sont éliminés sur (`icao24`, instant).

Le **checkpoint** Spark mémorise les offsets déjà traités. Après un arrêt, le job reprend exactement où il s'était arrêté : chaque message est écrit **une seule fois** (*exactly-once*, garanti par l'écriture transactionnelle Delta).

**Mesures lors du test du 21/12/2026** (25 appels, 12 minutes) :

| Mesure | Valeur |
|---|---|
| Avions par instantané | 2 110 à 2 287 (dont environ 1 880 en vol) |
| Débit Kafka | 60 à 80 messages/s en moyenne, pics de 100 msg/s |
| Latence Kafka → Silver | **29 à 32 s** (le lot dure 30 s : la latence est dominée par le rythme des lots) |
| Messages traités | 48 000, 0 erreur Kafka, 0 erreur API |
| Total `silver/opensky_states` | 150 220 lignes |

---

## 5. Couche Silver et qualité des données

### 5.1 Transformations Bronze → Silver

`spark_jobs/bronze_to_silver_bts.py` produit `silver/bts_flights` : **13 891 322 vols, 53 colonnes**, partitionnée par année et mois.

| Transformation | Raison |
|---|---|
| `FlightDate` en type `date`, heures `hhmm` en `timestamp` | Permet les calculs de durée et les jointures temporelles |
| `2400` converti en 00:00 du lendemain | Valeur BTS non standard, qui faisait échouer le cast |
| Vols de nuit : arrivée au lendemain si l'heure d'arrivée est inférieure à l'heure de départ | Sinon, certaines durées sont négatives |
| 5 causes de retard vides → `0` | Vides parce que le vol n'était pas en retard : 0 minute est la vraie valeur |
| 35 638 vols sans `Tail_Number` retirés (0,26 %) | Tous annulés avant l'attribution d'un avion, inutilisables pour l'effet cascade |
| Nouvelles colonnes `Weekend`, `TimeOfDay`, `IsHoliday` | Variables de calendrier utiles au dashboard et au modèle |
| Colonne `Flights` supprimée | Vaut toujours 1 |

Le fuseau horaire de Spark est fixé à **UTC** dans `spark_jobs/common.py`. Sans cela, les heures affichées dépendraient de la machine qui exécute le job : un bug réel rencontré pendant le projet, invisible sur une seule machine.

### 5.2 Contrôle qualité avec Great Expectations

`scripts/validate_silver.py` applique **12 règles** à la table Silver. Le pipeline quotidien **s'arrête** si une seule règle échoue : aucune donnée invalide n'atteint le Gold.

| # | Règle | Origine |
|---|---|---|
| 1-4 | `FlightDate`, `Origin`, `Dest`, `Reporting_Airline` jamais vides | Cahier des charges |
| 5 | `DepDel15` ∈ {0, 1} | Cahier des charges |
| 6 | `DepDelay` entre −100 et 2 000 min pour 99,99 % des vols | Cahier des charges, tolérance justifiée par les 230 retards réels > 2 000 min |
| 7 | `Origin` conforme à `^[A-Z]{3}$` | Cahier des charges |
| 8 | Nombre de lignes entre 10 et 20 millions (300 000 à 1 M par mois en mode mensuel) | Cahier des charges, détecte un mois manquant ou un doublement |
| 9 | `Dest` conforme à `^[A-Z]{3}$` | Ajoutée |
| 10 | `Tail_Number` jamais vide | Ajoutée : garantie du nettoyage Silver |
| 11 | `TimeOfDay` ∈ {Morning, Afternoon, Evening, Night} | Ajoutée |
| 12 | Clé (`FlightDate`, compagnie, numéro de vol, origine) unique | Ajoutée : aucun doublon |

**Résultat : 12 règles sur 12 validées** sur les 13,9 M de vols. Un rapport HTML (*Data Docs*) est produit à chaque exécution.

Les tables KPI ont en plus été vérifiées en SQL (`notebooks/sql_tests.ipynb`) : la somme des vols de chaque table KPI est égale au nombre de vols de Silver.

---

## 6. Couche Gold et feature engineering

### 6.1 Tables KPI pour le dashboard

`spark_jobs/silver_to_gold_kpi.py` produit six tables agrégées, exportées ensuite vers Postgres :

| Table | Grain | Lignes |
|---|---|---|
| `kpi_carrier_monthly` | compagnie × mois | 360 |
| `kpi_airport_monthly` | aéroport × mois (avec coordonnées pour la carte) | 8 091 |
| `kpi_route_monthly` | origine-destination × mois | 137 228 |
| `kpi_daily` | jour (avec moyennes glissantes sur 7 jours) | 731 |
| `kpi_weekday_hour` | compagnie × mois × jour de semaine × heure | 50 412 |
| `kpi_delay_causes` | compagnie × mois × cause de retard | 1 800 |

Chaque table garde les **numérateurs et dénominateurs** (`vols_retard`, `vols_operes`) et pas seulement le taux. Superset peut ainsi recalculer un taux juste quand on regroupe plusieurs lignes : la moyenne de taux mensuels donnerait le même poids à un petit et à un gros mois, ce qui est faux.

### 6.2 Features ML : la règle « T − 1 h »

La prédiction se fait à **T = 1 h avant le départ prévu**. **Chaque feature ne doit utiliser que ce qui est connu à T.** Sans cette règle, le modèle apprendrait à « tricher » (*fuite de données*). Utiliser le retard à l'arrivée du vol, par exemple, donnerait une AUC proche de 1 en test et un modèle inutilisable en réalité.

`spark_jobs/silver_to_gold_features.py` construit `gold/features_ml` : **13 727 115 vols, 28 colonnes**. Les vols annulés et ceux du 1er janvier 2023 (sans historique) sont retirés.

| Famille | Features | Comment la fuite est évitée |
|---|---|---|
| **Effet cascade** (même avion, `Tail_Number`) | `previous_flight_delay`, `tail_cumulative_delay_today`, `tail_flights_today`, `turnaround_min` | Seuls les vols de l'avion dont le retard est **connu à T** sont pris en compte (départ réel avant T) |
| Congestion récente | `origin_delay_rate_3h`, `carrier_delay_rate_3h`, `origin_hourly_load` | Fenêtre de T − 3 h à T − 15 min |
| Historique 30 jours | taux de retard compagnie, route, origine, destination | 30 jours **précédents**, jour même exclu, lissés vers la moyenne globale quand il y a peu de vols |
| Calendrier et vol | heure, jour, mois, week-end, férié, compagnie, distance, durée prévue | Connus dès la publication de l'horaire |

Les comparaisons d'heures entre deux aéroports se font **en UTC**, après conversion avec le fuseau de chaque aéroport. Sinon, un vol New York → Los Angeles semblerait arriver avant d'être parti.

Le calcul de l'effet cascade est le plus coûteux : il faut ordonner tous les vols de chaque avion dans la journée et décider, pour chacun, quels vols précédents étaient terminés à T. Spark le fait avec des **fonctions de fenêtre** (`Window.partitionBy("Tail_Number").orderBy(...)`), sans jointure de la table sur elle-même.

### 6.3 Enrichissement météo

`scripts/fetch_weather.py` récupère la météo horaire **Open-Meteo** (2023-2024) des **50 aéroports les plus fréquentés**, qui couvrent 79 % des départs et 79 % des arrivées. `spark_jobs/join_weather.py` ajoute **14 colonnes** (vent, rafales, précipitations, visibilité, température, type de temps) à l'heure du départ et de l'arrivée. Le résultat est `gold/features_ml_meteo`, 42 colonnes.

### 6.4 Découpage temporel

| Jeu | Période | Vols | Taux de retard |
|---|---|---|---|
| Entraînement | 02/01/2023 → 31/08/2024 | 11 379 574 | 21,5 % |
| Validation | sept.-oct. 2024 | 1 188 336 | 14,3 % |
| Test | nov.-déc. 2024 | 1 159 205 | 18,1 % |

Le découpage est **chronologique**, pas aléatoire. En production, le modèle prédit toujours le futur à partir du passé. Un découpage aléatoire mettrait des vols du même jour dans l'entraînement et dans le test, et les features d'effet cascade fuiraient de l'un à l'autre.

---

## 7. Modèles ML, métriques et importance des variables

### 7.1 Démarche

Tous les modèles prédisent `DepDel15` avec **le même découpage, les mêmes features et les mêmes métriques**. Le meilleur modèle est **choisi sur la validation**. Le test ne sert qu'à annoncer le score final, une seule fois, pour qu'il reste une estimation honnête.

- **Métrique principale : AUC-ROC.** Elle mesure la capacité à classer les vols du plus au moins risqué, indépendamment du seuil. Elle reste pertinente avec des classes déséquilibrées (20 % de retards).
- **Métriques secondaires** : PR-AUC (plus sévère sur la classe rare), précision, rappel et F1.
- **Seuil de décision** : celui qui maximise le F1 sur la validation (0,61 pour le modèle retenu), plutôt que 0,5 par défaut.
- **Déséquilibre** : les poids de classe compensent le ratio 80/20 (colonne de poids `weightCol` dans MLlib, poids par vol dans XGBoost).

Chaque entraînement est enregistré dans **MLflow** (paramètres, métriques, matrice de confusion, importance des variables, modèle).

### 7.2 Résultats

| Modèle | Jeu | AUC-ROC | PR-AUC | Seuil | Précision | Rappel | F1 |
|---|---|---|---|---|---|---|---|
| Régression logistique (MLlib) | validation | 0,7541 | 0,4268 | 0,46 | 0,425 | 0,467 | 0,445 |
| Random Forest (MLlib) | validation | 0,8026 | 0,6038 | 0,56 | 0,650 | 0,479 | 0,551 |
| GBT (MLlib) | validation | 0,8166 | 0,6262 | 0,60 | 0,674 | 0,489 | 0,567 |
| GBT (MLlib) | test | 0,8269 | 0,6744 | 0,60 | 0,661 | 0,546 | 0,598 |
| XGBoost | validation | 0,8254 | 0,6448 | 0,60 | 0,679 | 0,508 | 0,581 |
| XGBoost | test | 0,8353 | 0,6913 | 0,60 | 0,664 | 0,565 | 0,610 |
| **XGBoost + météo** | validation | **0,8287** | **0,6478** | 0,61 | 0,685 | 0,507 | **0,583** |
| **XGBoost + météo** | **test** | **0,8395** | **0,6956** | 0,61 | 0,678 | 0,562 | **0,615** |

![Comparaison des modèles](images/comparaison_modeles.png)

*Figure 3 — AUC-ROC des cinq modèles, en validation (gris) et en test (bleu). La régression logistique et le Random Forest, écartés dès la validation, n'ont pas été évalués sur le test.*

**Lecture des résultats :**

- **La régression logistique (0,754)** dépasse déjà l'objectif de 0,75. Elle ne capte cependant pas les interactions : un faible temps d'escale n'est grave que si le vol précédent est en retard.
- **Les arbres boostés** (GBT puis XGBoost) gagnent **+7 points d'AUC**. Les réglages du GBT ont été choisis par validation croisée (3 parts, 18 combinaisons) : profondeur 5, 100 itérations. XGBoost reste meilleur pour deux raisons : il s'entraîne sur le GPU en quelques minutes, ce qui a permis d'essayer des arbres plus profonds, et il utilise l'arrêt précoce (*early stopping*) sur la validation pour choisir le nombre d'arbres.
- **La météo** apporte un gain faible mais **constant** sur toutes les métriques : +0,003 d'AUC en validation et +0,004 en test.
- **Le test est meilleur que la validation** pour tous les modèles. Ce n'est pas une anomalie : septembre-octobre 2024 est une période calme (14,3 % de retards), où les retards sont plus rares et donc plus difficiles à repérer.

**Interprétation opérationnelle** (modèle retenu, test) : parmi les vols signalés « à risque », **68 % partent réellement en retard** (précision), et le modèle repère **56 % de tous les retards** (rappel), une heure à l'avance. Le seuil est réglable : le baisser repère plus de retards au prix de plus de fausses alertes.

**Modèle retenu : XGBoost + météo.** Il est enregistré dans le registre MLflow sous le nom `vols_delay_predictor`, avec l'alias **`staging`**, lu par le script de prédiction.

### 7.3 Importance des variables

![Importance des variables](images/importance_variables.png)

*Figure 4 — Les 12 variables les plus importantes du modèle XGBoost + météo (part du gain total). En bleu, les variables d'effet cascade.*

Les **trois premières variables**, toutes liées à la rotation du même avion, totalisent **70 % du gain** :

1. **retard cumulé de l'avion dans la journée** (30,2 %) ;
2. **temps d'escale prévu** (21,1 %) : une escale courte ne laisse aucune marge pour absorber un retard ;
3. **retard du vol précédent** (18,3 %).

Viennent ensuite la congestion récente de l'aéroport et de la compagnie (6 % chacune). Les 14 colonnes météo ne pèsent que **4 %** au total. Cela confirme l'hypothèse issue de l'exploration : **un retard naît surtout d'un retard précédent**. Prédire le premier retard de la journée est difficile, mais suivre sa propagation est très efficace.

### 7.4 Prédictions et suivi de la dérive

`spark_jobs/predict_upcoming_flights.py` charge le modèle `staging` et prédit les vols qui partent **dans l'heure suivante**. Il écrit le résultat dans `gold/predictions_live` : probabilité, décision, version du modèle, et retard réel pour suivre la performance. Comme les données BTS les plus récentes datent de décembre 2024, le « présent » est **simulé** par le paramètre `--maintenant` (par exemple `2024-12-20 14:00`). Le calcul est exactement celui de la production : seules les données antérieures à cette heure sont utilisées.

À chaque lot, le script calcule aussi la **dérive** des features (*Population Stability Index*, PSI) sur les 7 derniers jours par rapport à l'entraînement, dans `gold/drift_metrics`. Un PSI supérieur à 0,25 sur une feature déclenche une alerte. Les taux sur 30 jours, quasi constants sur une semaine, sont classés « lents » et exclus de l'alerte, car leur PSI serait élevé par construction.

---

## 8. Orchestration Airflow et monitoring

### 8.1 Les DAG

| DAG | Planification | Rôle |
|---|---|---|
| `pipeline_vols_daily` | chaque jour, 3 h | Toute la chaîne batch, de BTS jusqu'à Postgres |
| `retrain_weekly` | dimanche, 4 h | Réentraîne XGBoost et ne remplace le modèle `staging` que s'il est meilleur |
| `maintenance_rgpd` | dimanche, 5 h | Purge des données au-delà des durées de conservation (section 10) |
| `verifier_environnement` | manuel | Vérifie Java, Spark, Delta, MinIO et la connexion au PC de calcul |

**`pipeline_vols_daily`** compte **10 tâches** :

```
synchroniser
  → telecharger_bts
  → bronze_to_silver_bts
  → validate_silver_ge
       ├─ branche prédiction : silver_to_gold_features → join_weather → predict_upcoming
       └─ branche KPI        : silver_to_gold_kpi
  → rapatrier          (attend les deux branches)
  → export_postgres
```

La branche KPI et la branche prédiction partent toutes deux de la validation Great Expectations. **Si la qualité échoue, rien n'est publié.** Chaque tâche est relancée une fois après 2 minutes en cas d'échec, et elle est arrêtée au bout d'une heure. Un échec définitif est signalé dans les journaux d'alerte. Le DAG est paramétrable : mois à traiter et heure simulée de prédiction.

![Exécution réussie du pipeline quotidien](images/airflow_pipeline.png)

*Figure 5 — Exécution réussie de `pipeline_vols_daily` dans Airflow : les 10 tâches en succès, 14 minutes au total. La plus longue est l'export vers Postgres (5 min 17 s).*

**`retrain_weekly`** entraîne 6 combinaisons d'hyperparamètres sur le GPU. Il compare ensuite l'AUC de validation du nouveau modèle à celle du modèle `staging`, et ne promeut le nouveau modèle que s'il fait mieux. Un réentraînement ne peut donc pas dégrader la production. Test du 21/12/2026 : 6 essais en 3,7 minutes sur le GPU, AUC de validation 0,8287, égale à celle du modèle en service, qui a donc été conservé.

### 8.2 Monitoring du flux temps réel

La supervision suit la chaîne classique **exporteurs → Prometheus → Grafana**. Prometheus interroge cinq sources toutes les 10 secondes :

| Source | Métriques principales |
|---|---|
| Producteur OpenSky (port 8001) | avions suivis (en vol / au sol), messages envoyés, erreurs API par type, crédits restants, durée des appels |
| Job Spark Streaming (port 8002) | offsets traités par partition, latence Kafka → Silver, durée des lots |
| Driver Spark (port 4040) | métriques internes de Spark (mémoire, tâches) |
| kafka-exporter | offset de fin de chaque partition du topic |
| Prometheus | son propre état |

Le **consumer lag**, le nombre de messages en attente, se calcule par différence entre l'offset de fin dans Kafka et l'offset traité par Spark. **Deux alertes** sont définies :

- **AucunMessageOpenSky** : aucun message depuis 5 minutes (producteur arrêté, quota épuisé, API en panne) ;
- **LagStreamingEleve** : plus de 20 000 messages en attente pendant 2 minutes (Spark ne suit plus).

L'alerte est aussi configurée dans Grafana, avec un point de contact par e-mail. L'envoi réel nécessite un serveur SMTP, désactivé par défaut (section 11).

---

## 9. Visualisation : Superset et Grafana

### 9.1 Dashboard métier Superset

Le dashboard **« Suivi des retards vols »** s'adresse à un responsable des opérations. Il contient **9 graphiques** et **3 filtres** (année, mois, compagnie). Tous ses graphiques lisent les tables Gold exportées dans Postgres :

| Graphique | Question à laquelle il répond |
|---|---|
| Vols programmés · Taux de retard global (2 indicateurs) | Quel est le volume, et quelle part des vols part en retard ? |
| Évolution mensuelle du taux de retard | Le retard augmente-t-il ? Quels mois sont les pires (été, fêtes) ? |
| Top 10 compagnies par taux de retard | Quelle compagnie est la moins ponctuelle ? |
| Top 10 aéroports par retard moyen (≥ 50 vols/jour) | Où sont les points chauds parmi les grands aéroports ? |
| Carte du retard moyen par État | Quelles régions des États-Unis sont les plus touchées ? |
| Causes des retards (minutes) | Retard dû à la compagnie, à la météo, au contrôle aérien (NAS), à la sécurité ou à l'avion précédent ? |
| Heatmap jour × heure de départ | À quel moment de la semaine les retards sont-ils les plus probables ? |
| Prédictions : vols les plus à risque | Quels vols de l'heure suivante vont partir en retard ? |

![Dashboard Superset](images/superset_dashboard.png)

*Figure 6 — Dashboard Superset « Suivi des retards vols ». Il montre par exemple que Frontier (F9) a le taux de retard le plus élevé (29,3 % sur 2023-2024), et que les retards se concentrent en fin de journée (heatmap), ce qui confirme l'effet cascade.*

### 9.2 Dashboard technique Grafana

Le dashboard **« Pipeline Temps Réel »** s'adresse à l'équipe technique. Il se rafraîchit toutes les 10 secondes et contient 11 panneaux : nombre d'avions suivis, heure et ancienneté du dernier message, latence, crédits OpenSky restants, messages traités, débit Kafka (écrits et lus), consumer lag, erreurs API par minute, avions en vol et au sol, durée des appels et des lots (95e centile).

![Dashboard Grafana](images/grafana_temps_reel.png)

*Figure 7 — Dashboard Grafana pendant le test du 21/12/2026 : 2 238 avions suivis, latence de 29 s, 48 000 messages traités. Les débits écrits et lus se superposent (Spark suit le rythme), le lag oscille entre 2 000 et 4 000 messages au rythme des lots de 30 s, et aucune erreur API n'est survenue.*

Le dashboard, la source de données et les alertes sont **provisionnés par fichiers** (`grafana/provisioning/`) : un `docker compose up` les recrée à l'identique, sans clic manuel.

---

## 10. Gouvernance et RGPD

### 10.1 Catalogue et lignage

`docs/data_catalog.md` décrit les **17 tables** : propriétaire, couche, format, volume, schéma, script producteur, tables amont et présence de données personnelles. Ces informations sont aussi écrites **dans les tables Delta elles-mêmes**, sous forme de propriétés (`TBLPROPERTIES`) posées par `scripts/catalogue_delta.py`. On les relit avec `DESCRIBE DETAIL`, et la documentation voyage donc avec la donnée. Le lignage est représenté dans la figure 2.

### 10.2 Données personnelles

| Donnée | Personnelle ? | Justification |
|---|---|---|
| BTS (`Tail_Number`) | Non | Immatriculation d'un avion de ligne, appartenant à une compagnie (personne morale) |
| OpenSky (`icao24`, `callsign`) d'un avion de ligne | Non | Même raisonnement |
| OpenSky d'un **avion privé** | **Oui, indirectement** | L'immatriculation d'un avion privé permet de retrouver son propriétaire, une personne physique, et la position révèle ses déplacements |
| Météo, KPI, prédictions | Non | Données agrégées ou sans lien avec une personne |

**Mesures appliquées** (`docs/rgpd.md`) :

- **Pseudonymisation**. Pour les avions sans compagnie identifiée, `icao24` et `callsign` sont remplacés en Silver par un **hachage salé** (`SHA-256(sel + valeur)`, préfixe `h:`). Le sel est un secret de 48 caractères conservé dans `.env`. Les lignes écrites avant cette mesure ont été traitées une fois : **3 789 lignes** d'avions privés pseudonymisées.
- **Minimisation**. Seule la zone USA est collectée, et seuls les champs utiles sont gardés.
- **Durées de conservation**. Kafka 7 jours, Bronze OpenSky 90 jours, Silver OpenSky 365 jours, Prometheus 7 jours. Elles sont appliquées chaque semaine par le DAG `maintenance_rgpd` (`DELETE`, puis `VACUUM` pour effacer physiquement les fichiers).
- **Droits des personnes**. `scripts/rgpd.py acces --icao24 …` liste ce que le lakehouse contient sur un avion (droit d'accès). `supprimer --icao24 …` l'efface du Bronze et du Silver (droit à l'effacement). Ces opérations reposent sur le `DELETE` de Delta Lake, impossible sur du Parquet brut.
- **Base légale**. Intérêt légitime (projet pédagogique). Les données OpenSky sont utilisées dans le cadre de leur licence non commerciale.

### 10.3 Sécurité

| Mesure | État |
|---|---|
| Secrets (clés OpenSky, mots de passe, sel) uniquement dans `.env`, exclu de Git | En place |
| Services exposés sur `127.0.0.1` seulement | En place |
| **RBAC Superset à 3 rôles** : Admin, Analyste (dashboards + SQL Lab), Lecteur (consultation seule) | En place, testé |
| Superset lit Postgres avec un compte en **lecture seule** (`gold_lecture`) | En place, testé : `DELETE` refusé |
| Cookies de session `HttpOnly` et `SameSite`, session de 8 h | En place |
| Images Docker épinglées, revue de chaque PR avant fusion | En place |
| Kafka SASL/SCRAM, TLS, chiffrement au repos MinIO | Documentés, non activés (section 11) |

Test des rôles (`superset/roles.py`), refait le 21/12/2026 :

| Compte | Voir le dashboard | Données des graphiques | SQL Lab | Créer un graphique |
|---|---|---|---|---|
| admin | oui | oui | oui | oui |
| analyste | oui | oui | oui | oui |
| lecteur | oui | oui | **non** | **non** |

---

## 11. Limites et améliorations possibles

| Limite | Conséquence | Amélioration |
|---|---|---|
| **Pas de prédiction sur les vols OpenSky en direct** | Les deux voies Lambda se rejoignent dans le lakehouse, mais le modèle prédit des vols BTS, pas les avions vus en direct | Récupérer les horaires du jour (API de type FlightAware ou AeroDataBox), relier un avion OpenSky à son vol par `Reporting_Airline` + `flight_number` (colonnes déjà présentes en Silver), puis prédire en streaming |
| **« Présent » simulé (décembre 2024)** | BTS publie avec environ deux mois de retard : pas de prédiction sur la journée réelle | Même solution : source d'horaires en temps réel |
| **Spark en mode local, 8 Go de RAM** | Calculs lourds déportés sur un second PC, et une partie de la chaîne dépend de sa disponibilité | Cluster Spark ou service managé (Databricks, EMR). Le code ne change pas. Le mode `local` d'Airflow sert de plan B |
| **Connexion SSH Airflow → PC de calcul** | Une coupure réseau fait échouer la tâche alors que le calcul continue à distance (observé une fois lors d'un réentraînement) | Écrire les journaux dans un fichier distant et suivre l'état par sondage, ou utiliser un exécuteur distribué (Celery, Kubernetes) |
| **Sécurité Kafka et MinIO** | Kafka sans authentification, pas de TLS, pas de chiffrement au repos | Activer SASL/SCRAM (recette dans `docs/securite.md`), TLS et SSE sur MinIO, dès qu'on sort du poste local |
| **Alertes e-mail non envoyées** | Les alertes s'affichent dans Grafana, mais aucun serveur SMTP n'est configuré | Renseigner `GF_SMTP_*` dans `.env`, ou utiliser un webhook (Slack, Teams) |
| **Météo sur 50 aéroports** | 21 % des vols sans météo | Étendre aux aéroports suivants, mais le gain attendu est faible (4 % de l'importance) |
| **Premier retard de la journée** | L'effet cascade explique la propagation, pas l'origine | Ajouter les retards annoncés par la FAA (programmes de régulation au sol), l'état de l'équipage, la maintenance |
| **Projet réalisé seul** | Pas de revue croisée entre membres | Toutes les étapes sont passées par des PR relues avant fusion |

---

## 12. Conclusion

SkyPulse répond à la question posée : **une heure avant le départ, il est possible de prédire les retards avec une AUC-ROC de 0,84**. Parmi les vols signalés, 68 % partent effectivement en retard. L'étude montre surtout **pourquoi** : 70 % de l'information vient de l'effet cascade (retard cumulé de l'avion, escale, vol précédent), loin devant la météo (4 %). Ce résultat a une conséquence concrète : pour réduire les retards, il faut d'abord protéger les rotations, avec des escales plus longues en fin de journée et des avions de réserve sur les rotations chargées.

Sur le plan technique, le projet met en œuvre une chaîne BigData complète et reproductible :

- un lakehouse **Delta Lake en médaillon** de 13,9 millions de vols, contrôlé par **12 règles de qualité** ;
- une **architecture Lambda** dont la voie temps réel (OpenSky → Kafka → Spark Structured Streaming) traite environ 2 200 avions toutes les 90 s avec une latence d'environ 30 s ;
- une **orchestration Airflow** quotidienne et hebdomadaire, répartie sur deux machines ;
- deux **dashboards** adaptés à deux publics : Superset pour le métier, Grafana pour la technique ;
- une **gouvernance** documentée et appliquée : catalogue, lignage, pseudonymisation, durées de conservation, rôles.

Les limites principales sont la prédiction sur des vols réellement en cours et la sécurisation des flux. Elles sont identifiées, et le schéma des données permet déjà de les lever : les colonnes qui relient un avion OpenSky à un vol BTS existent dans la couche Silver.

---

## Annexe : reproduire les résultats

Toutes les commandes sont détaillées dans le `README.md` du dépôt. En résumé :

```bash
docker compose up -d                                  # MinIO, Kafka, Airflow, Superset, Prometheus, Grafana
python scripts/ingest_bts.py                          # BTS -> Bronze
python spark_jobs/bronze_to_silver_bts.py             # Silver
python scripts/validate_silver.py                     # 12 règles Great Expectations
python spark_jobs/silver_to_gold_features.py          # features ML
python spark_jobs/train_model_xgboost.py --meteo      # modèle (--device cuda avec un GPU)
python scripts/ingest_opensky.py                      # flux temps réel (terminal 1)
python spark_jobs/bronze_to_silver_opensky.py         # flux temps réel (terminal 2)
```

| Document | Contenu |
|---|---|
| `docs/data_dictionary.md` | Colonnes, valeurs manquantes, constats de l'exploration |
| `docs/data_catalog.md` | Catalogue des 17 tables et lignage |
| `docs/resultats_modeles.md` | Résultats détaillés des modèles |
| `docs/rgpd.md`, `docs/securite.md` | Gouvernance |
| `docs/plan_demo.md` | Déroulé de la démonstration et plan B |
