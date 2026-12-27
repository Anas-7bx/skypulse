# SkyPulse — Suivi des vols en temps réel et prédiction des retards

Projet académique EMSI — *Processus décisionnel BigData* · Anas Habachi · Ilyas Edhoum · 2026

## Présentation

SkyPulse est une plateforme décisionnelle de bout en bout sur le trafic aérien américain. Elle répond à une question métier simple : **quels vols vont partir en retard, et pourquoi ?** Pour cela, elle combine deux sources : l'historique officiel des vols du *Bureau of Transportation Statistics* (BTS, 13,9 millions de vols en 2023-2024) et les positions des avions en direct fournies par l'API OpenSky.

L'architecture suit le modèle **Lambda**. Une **couche batch** traite l'historique BTS dans un lakehouse Delta Lake en médaillon (Bronze → Silver → Gold), contrôlé par Great Expectations : elle calcule les indicateurs du dashboard et entraîne un modèle XGBoost qui prédit, une heure avant le départ, si un vol aura au moins 15 minutes de retard (AUC-ROC **0,84** sur le test). Une **couche temps réel** envoie les positions OpenSky dans Kafka, puis Spark Structured Streaming les écrit en continu dans le lakehouse.

Airflow orchestre la chaîne batch chaque jour et réentraîne le modèle chaque semaine (suivi dans MLflow). Les résultats sont présentés dans **Superset** (dashboard métier « Suivi des retards vols ») et **Grafana** (supervision du flux temps réel). La gouvernance est documentée : catalogue de données, RGPD, sécurité.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        BTS[(BTS<br/>13,9 M vols)]
        OS[(API OpenSky)]
        OM[(API Open-Meteo)]
    end
    subgraph Batch["Couche batch (Airflow, chaque jour)"]
        B[Bronze] --> S[Silver<br/>+ Great Expectations] --> G[Gold<br/>KPI · features ML]
        G --> ML[XGBoost<br/>MLflow]
        ML --> P[Prédictions]
    end
    subgraph Stream["Couche temps réel"]
        K{{Kafka}} --> SS[Spark Structured<br/>Streaming]
    end
    BTS --> B
    OM --> G
    OS --> K
    SS --> B2[Bronze / Silver<br/>OpenSky]
    G --> PG[(Postgres)] --> SUP[Superset]
    P --> PG
    K -. métriques .-> PR[Prometheus] --> GR[Grafana]
    SS -. métriques .-> PR
    subgraph Lake["Lakehouse Delta Lake (MinIO S3)"]
        B
        S
        G
        B2
    end
```

*Les calculs lourds (Spark sur 13,9 M de lignes, entraînement GPU) peuvent tourner sur un second PC, piloté en SSH par Airflow (variable `mode_execution` = `bureau`), ou sur le PC local (`local`). Voir [docs/data_catalog.md](docs/data_catalog.md) pour le lignage détaillé.*

## Stack technique

| Rôle | Outil | Version |
|---|---|---|
| Langage | Python | 3.11 |
| Calcul distribué | Apache Spark (PySpark) | 3.5.3 |
| Format de table | Delta Lake | 3.2.0 |
| Stockage objet S3 | MinIO | 2026-08 |
| Flux temps réel | Apache Kafka (KRaft) | 3.9.0 |
| Qualité des données | Great Expectations | 1.25 |
| Machine learning | XGBoost, Spark MLlib, MLflow | 3.2 · 3.5.3 · 3.18 |
| Orchestration | Apache Airflow | 3.4.1 |
| Dashboard métier | Apache Superset (+ PostgreSQL 16) | 6.1.0 |
| Supervision | Prometheus, Grafana, kafka-exporter | 3.17 · 13.3 · 1.12 |
| Conteneurs | Docker Desktop / Docker Compose | — |
| Java (pour Spark) | Temurin JDK | 17 |

## Prérequis

- **Windows 10/11, macOS ou Linux**, 8 Go de RAM au minimum (16 Go conseillés), 20 Go de disque libre.
- **Python 3.11**, **Java 17** (variable `JAVA_HOME` définie), **Docker Desktop** (4 Go de mémoire alloués au minimum).
- Un compte gratuit **OpenSky Network** avec un client API (*Account → API Client*), pour le flux temps réel.

## Installation pas à pas

```bash
# 1. Récupérer le projet
git clone https://github.com/Anas-7bx/skypulse.git
cd skypulse

# 2. Environnement Python
python -m venv venv
venv\Scripts\activate          # Windows  (Linux/macOS : source venv/bin/activate)
pip install -r requirements.txt

# 3. Secrets : copier le modèle puis remplir chaque valeur (mots de passe longs et aléatoires)
copy .env.example .env         # Linux/macOS : cp .env.example .env
python -c "import secrets; print(secrets.token_urlsafe(24))"   # pour générer chaque mot de passe
```

Dans `.env`, renseigner au minimum : `MINIO_ROOT_USER`/`MINIO_ROOT_PASSWORD`, `LAKE_PATH=s3a://lakehouse`, `OPENSKY_CLIENT_ID`/`OPENSKY_CLIENT_SECRET`, les mots de passe Airflow, Superset, Grafana et Postgres, `AIRFLOW_FERNET_KEY` (`python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`) et `OPENSKY_PSEUDO_SEL`. Chaque variable est commentée dans `.env.example`.

```bash
# 4. Démarrer les services (premier lancement : construction des images, ~10 min)
docker compose up -d minio kafka kafka-init
docker compose up -d superset-db superset-init superset
docker compose up -d prometheus grafana kafka-exporter
docker compose up -d airflow-init airflow-apiserver airflow-scheduler airflow-dag-processor

# 5. Vérifier l'environnement (Java, Spark, Delta, MinIO)
python scripts/verifier_environnement.py
```

**Charger les données** (batch, ~30 min de téléchargement puis ~1 h de calcul sur 8 Go de RAM) :

```bash
python scripts/ingest_bts.py                       # 24 mois BTS -> data/bronze/bts (~364 Mo)
python scripts/upload_bronze_minio.py              # Bronze vers MinIO
python spark_jobs/bronze_to_silver_bts.py          # Silver (13,9 M vols)
python scripts/validate_silver.py                  # contrôle Great Expectations
python spark_jobs/silver_to_gold_kpi.py            # 6 tables KPI
python spark_jobs/silver_to_gold_features.py       # features ML
python scripts/fetch_weather.py                    # météo Open-Meteo
python spark_jobs/join_weather.py
python spark_jobs/prepare_ml_dataset.py            # train / validation / test
python spark_jobs/train_model_xgboost.py --meteo   # modèle (ajouter --device cuda avec un GPU NVIDIA)
python spark_jobs/register_model.py --modele xgboost_meteo
python spark_jobs/predict_upcoming_flights.py
python spark_jobs/export_gold_to_postgres.py       # tables du dashboard -> Postgres
python superset/dashboards/dashboard.py importer   # dashboard Superset
python superset/roles.py                           # 3 rôles Superset + comptes de démonstration
```

Ensuite, Airflow refait toute la chaîne batch chaque jour (DAG `pipeline_vols_daily`) : il suffit d'activer le DAG dans l'interface.

## Mettre à jour une installation existante

Pour qui a déjà le projet installé et récupère les ajouts de la reprise sur macOS : portail web, prototype ETA, suivi des
avions sur carte, alertes, maintenance du lakehouse.

**1. Récupérer le code.** Une fois la Pull Request fusionnée, `git switch main` puis `git pull`. Avant la fusion, la branche
se trouve sur le fork d'Ilyas :

```bash
git fetch https://github.com/ILyas394/skypulse.git feat/reprise-locale-macos:feat/reprise-locale-macos
git switch feat/reprise-locale-macos
```

**2. Compléter `.env`** avec les variables apparues dans `.env.example` (`.env` n'est jamais sur GitHub) :

```
AIRFLOW_PORTAIL_PASSWORD=<mot de passe au choix>   # compte Airflow en lecture seule du portail
AIRFLOW_SPARK_DRIVER_MEMORY=3g                     # 1500m si Docker dispose de moins de 8 Go
PORTAIL_ADRESSE=127.0.0.1                          # 0.0.0.0 pour ouvrir le portail au réseau local
```

**3. Reconstruire et relancer les services.** Cette commande crée le conteneur du portail, relance `airflow-init` (création du
compte `portail`) et recharge Prometheus (nouvelles alertes) :

```bash
docker compose up -d --build
```

Aucune nouvelle bibliothèque Python : `pip install -r requirements.txt` suffit. Le portail est sur http://localhost:8085.

**4. Choisir où Airflow calcule.** La variable Airflow `mode_execution` (Admin > Variables) vaut `local` (calcul dans le
conteneur Airflow, sur MinIO) ou `bureau` (calcul sur le PC de calcul en SSH via Tailscale). **Sans cette variable, Airflow
prend `bureau`** : sans accès à ce PC, les tâches échouent aussitôt sur une erreur de connexion. Dans ce cas :

```bash
docker exec skypulse-airflow-scheduler airflow variables set mode_execution local
```

**5. Ce que le pull n'apporte pas.** Les données, les modèles et l'historique MLflow sont ignorés par Git : chacun garde les
siens.

| Élément | À faire |
|---|---|
| Lakehouse (MinIO, `data/`) | Rejouer la chaîne batch : DAG `pipeline_vols_daily`, ou les commandes de « Charger les données » |
| Modèle ETA (`models/eta_arrivee/`) | Laisser tourner le flux OpenSky quelques heures, puis `python spark_jobs/train_eta.py` |
| Tables Postgres `eta_live`, `eta_evaluation_heure`, `trajectoires` | Créées au premier lancement de `python spark_jobs/predict_eta_live.py` |

Sans modèle ETA, les pages « Arrivées » et « Suivi des avions » du portail restent vides ; les autres pages fonctionnent.

**6. Flux temps réel.** Sur macOS, `scripts/temps_reel.sh demarrer` lance les programmes (producteur OpenSky, streaming Spark,
prédiction ETA, MLflow), les relance automatiquement s'ils s'arrêtent et empêche la mise en veille (`caffeinate`). Sous Windows,
l'équivalent est `scripts/temps_reel.ps1` (mêmes actions, sans macOS) :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\temps_reel.ps1 demarrer   # ou arreter | etat | journaux [nom]
powershell -ExecutionPolicy Bypass -File scripts\temps_reel.ps1 installer  # démarrage à l'ouverture de session
```

```bash
python scripts/ingest_opensky.py               # terminal 1 : OpenSky -> Kafka
python spark_jobs/bronze_to_silver_opensky.py  # terminal 2 : Kafka -> Delta Bronze/Silver
python spark_jobs/predict_eta_live.py          # terminal 3 : prédictions ETA et trajectoires, toutes les 60 s
```

## Commandes de démonstration

**Flux temps réel** (deux terminaux) :

```bash
python scripts/ingest_opensky.py                    # terminal 1 : OpenSky -> Kafka, toutes les 90 s
python spark_jobs/bronze_to_silver_opensky.py       # terminal 2 : Kafka -> Delta Bronze/Silver, toutes les 30 s
```

**Pipeline batch** : dans Airflow, DAG `pipeline_vols_daily` → *Trigger* (paramètres `mois`, ex. `2024-12`, et `maintenant`, ex. `2024-12-20 14:00`, l'heure simulée des prédictions).

**Interfaces** (toutes sur `localhost` uniquement) :

| Interface | URL | Identifiant |
|---|---|---|
| **Portail SkyPulse** — point d'entrée unique (KPI, vols à risque, modèle, temps réel, état des services) | http://localhost:8085 | — (lecture seule) |
| Superset — dashboard « Suivi des retards vols » | http://localhost:8089/superset/dashboard/suivi-retards-vols/ | `admin` / `SUPERSET_ADMIN_PASSWORD` |
| Grafana — « Pipeline Temps Réel » | http://localhost:3000 | `admin` / `GRAFANA_ADMIN_PASSWORD` |
| Airflow | http://localhost:8088 | `admin` / `AIRFLOW_ADMIN_PASSWORD` |
| MLflow | http://localhost:5000 (après `mlflow ui --backend-store-uri sqlite:///mlflow/mlflow.db`) | — |
| Kafka UI | http://localhost:8080 | — |
| MinIO (console) | http://localhost:9001 | `MINIO_ROOT_USER` |
| Prometheus | http://localhost:9090 | — |

**Connexion au portail.** Deux comptes, sans cookie : le navigateur garde un jeton signé en mémoire d'onglet (`sessionStorage`) et le
renvoie à chaque requête ; fermer l'onglet déconnecte. Les mots de passe sont dans `.env` (`PORTAIL_ADMIN_PASSWORD`,
`PORTAIL_ANALYSTE_PASSWORD`, `PORTAIL_SECRET` pour signer les jetons ; modèle dans `.env.example`).

| Identifiant | Accès |
|---|---|
| `admin` | toutes les pages, dont **Modèle** et **Plateforme** |
| `analyste` | sans **Modèle** ni **Plateforme** : le serveur refuse aussi leurs API (403) |

Après cinq mots de passe faux, la connexion est bloquée cinq minutes pour l'adresse concernée. Projet académique : pas de
HTTPS, de comptes en base ni de réinitialisation de mot de passe.

**Portail SkyPulse** (`portail/`, service `portail` de `docker-compose.yml`) : FastAPI + interface web sans dépendance externe,
thème clair / sombre. Six pages : vue d'ensemble, retards (filtres année / mois / compagnie), vols à risque (`predictions_live`),
modèle (MLflow : métriques, importance des features, réglages testés, dérive PSI), temps réel (métriques Prometheus du flux
OpenSky) et plateforme (santé des 10 services, exécutions des DAG Airflow, liens vers les outils). Tout est en **lecture seule** :
compte Postgres `gold_lecture`, compte Airflow `portail` (rôle Viewer, mot de passe `AIRFLOW_PORTAIL_PASSWORD`, créé par
`airflow/init.sh`), dossier `mlflow/` monté en `:ro`. Accès protégé par une page de connexion (voir ci-dessous).

**Prototype ETA temps réel** (page « Arrivées » du portail) : à partir du flux OpenSky, heure d'atterrissage prédite pour les
avions de compagnies en approche. `python spark_jobs/train_eta.py` (entraînement sur les atterrissages observés, MLflow
`skypulse_eta`) puis `python spark_jobs/predict_eta_live.py` (en continu, toutes les 60 s → Postgres `eta_live`).
Logique dans `spark_jobs/eta_commun.py`.
**Suivi des avions** (page « Suivi » du portail) : carte en direct des avions de compagnies, recherche d'un vol, trajectoire
sur les 3 dernières heures (table Postgres `trajectoires`, tenue à jour par `predict_eta_live.py`).
**Flux temps réel sur le Mac** : `scripts/temps_reel.sh demarrer | arreter | etat` (relance automatique, pas de mise en veille). Prototype : quelques heures de flux ne suffisent pas pour une précision fiable.

## Résultats ML

Prédiction de `DepDel15` (retard au départ ≥ 15 min), **1 h avant le départ prévu**. Découpage temporel : entraînement jusqu'à août 2024 (11,4 M vols), validation sept.-oct. 2024, test nov.-déc. 2024. Détails : [docs/resultats_modeles.md](docs/resultats_modeles.md).

| Modèle | AUC-ROC validation | AUC-ROC test | F1 test |
|---|---|---|---|
| Régression logistique | 0,754 | — | — |
| Random Forest | 0,803 | — | — |
| GBT (Spark MLlib) | 0,817 | 0,827 | 0,598 |
| XGBoost | 0,825 | 0,835 | 0,610 |
| **XGBoost + météo (retenu)** | **0,829** | **0,840** | **0,615** |

**Variables les plus importantes** (part du gain total) : retard cumulé de l'avion dans la journée (30 %), temps d'escale prévu (21 %), retard du vol précédent du même avion (18 %), taux de retard de l'aéroport (6 %) et de la compagnie (6 %) sur les 3 dernières heures. L'**effet cascade** domine : un avion déjà en retard le reste. La météo ajoute 4 % de l'importance.

## Captures d'écran

![Dashboard Superset « Suivi des retards vols »](docs/images/superset_dashboard.png)
*Dashboard Superset : 9 graphiques, filtres année, mois et compagnie.*

![Dashboard Grafana « Pipeline Temps Réel »](docs/images/grafana_temps_reel.png)
*Dashboard Grafana : avions suivis, débit Kafka, lag Spark Streaming, latence, erreurs API (rafraîchi toutes les 10 s).*

## Documentation

| Document | Contenu |
|---|---|
| [docs/data_dictionary.md](docs/data_dictionary.md) | Colonnes de chaque table, règles de calcul |
| [docs/data_catalog.md](docs/data_catalog.md) | Catalogue des 16 tables, propriétaires, lignage |
| [docs/resultats_modeles.md](docs/resultats_modeles.md) | Comparaison des modèles |
| [docs/rgpd.md](docs/rgpd.md) | Données personnelles, conservation, pseudonymisation, droits |
| [docs/securite.md](docs/securite.md) | Secrets, rôles, chiffrement, GitHub |
| [docs/rapport.md](docs/rapport.md) · [PDF](docs/rapport.pdf) | Rapport technique (18 pages) |
| [docs/slides_soutenance.pptx](docs/slides_soutenance.pptx) · [PDF](docs/slides_soutenance.pdf) | Support de soutenance (15 diapositives) |
| [docs/plan_demo.md](docs/plan_demo.md) | Déroulé de la démonstration et plan B |

## Structure du dépôt

```
airflow/            DAGs (pipeline quotidien, réentraînement, RGPD), image Docker
docs/               documentation, rapport, captures
grafana/            dashboard « Pipeline Temps Réel » et provisioning
great_expectations/ suites de contrôle qualité
monitoring/         configuration Prometheus et règles d'alerte
notebooks/          exploration des données, tests SQL
scripts/            ingestion (BTS, OpenSky, météo), contrôles, RGPD
spark_jobs/         Bronze -> Silver -> Gold, ML, prédictions, export Postgres
superset/           image, configuration, dashboard, rôles
docker-compose.yml  tous les services
```

## Auteur

**Anas Habachi** — EMSI, filière Big Data. Projet prévu pour un trinôme (R1 ingestion et lakehouse, R2 ML, R3 orchestration et visualisation), réalisé seul.

## Licences des données

BTS : domaine public (US DOT) · OpenSky Network : usage non commercial pour la recherche et l'enseignement · Open-Meteo : CC BY 4.0.
