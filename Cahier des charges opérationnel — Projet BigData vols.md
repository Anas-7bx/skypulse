# Cahier des charges opérationnel — Projet BigData vols

Dec 6, 2026 · @anas · Échéance Dec 13, 2026

Document de référence pour le trinôme et pour Claude Code. Chaque étape est autonome, avec son responsable, ses prérequis, ses tâches et son critère de validation.

## 1. Contexte, objectifs et cas métier

**Projet académique EMSI** — Processus Décisionnel BigData, 5e année IA & Data Science, en trinôme, livraison le 13 décembre 2026.

### Cas métier

Les retards aériens coûtent chaque année des milliards aux compagnies, aux aéroports et aux passagers : pénalités d'indemnisation (règlement UE 261/2004), ruptures de correspondances, immobilisation d'équipages. Un retard isolé se propage en cascade sur toute la journée via la rotation des avions et les créneaux ATC.

### Objectifs

Construire une plateforme décisionnelle de bout en bout qui :

1. Ingère en batch l'historique des vols US (14M de vols, 2023-2024) depuis le Bureau of Transportation Statistics
2. Ingère en temps réel les positions ADS-B via l'API OpenSky Network
3. Stocke les données en lakehouse médaillon Delta Lake (Bronze, Silver, Gold)
4. Contrôle la qualité des données avec Great Expectations
5. Expose un cube analytique via Spark SQL
6. Entraîne un modèle Spark MLlib pour prédire les retards au départ
7. Orchestre le pipeline avec Airflow et suit les expériences dans MLflow
8. Restitue les résultats dans un dashboard Superset et un monitoring Grafana temps réel
9. Documente la gouvernance (catalogue de métadonnées, sécurité, RGPD)

### Questions prédictives visées

- **Classification binaire** : un vol au départ dans les 2 prochaines heures aura-t-il plus de 15 minutes de retard ? (cible principale)
- **Régression** : quelle est la durée attendue du retard en minutes ? (cible secondaire)
- **Analytique** : quelles compagnies, routes et aéroports concentrent les retards ? Quels facteurs exogènes y contribuent le plus ?

## 2. Rôles et répartition dans le trinôme

Trois rôles exclusifs pour éviter les chevauchements et les conflits Git. Chaque rôle a son dossier dédié dans le dépôt.

### R1 — Ingestion, Lakehouse, Qualité

**Responsable :** Anas Habachi

**Périmètre :**

- Téléchargement et conversion des données BTS en Parquet Bronze
- Connecteur OpenSky WebSocket vers Kafka
- Pipeline Spark Bronze → Silver (nettoyage, typage, déduplication)
- Suites Great Expectations sur la couche Silver
- Modélisation des schémas Delta Lake

**Dossiers appartenant à ce rôle :**

- `scripts/ingest_*.py`
- `spark_jobs/bronze_to_silver_*.py`
- `great_expectations/`

### R2 — Analytics et Machine Learning

**Responsable :** à désigner

**Périmètre :**

- Pipeline Spark Silver → Gold (agrégats, features ML)
- Cube analytique Spark SQL par aéroport, compagnie, créneau
- Feature engineering (rolling, effet cascade, météo)
- Entraînement des modèles MLlib (LogisticRegression, RandomForest, GBT)
- Tuning et évaluation (AUC-ROC, F1)
- Suivi des expériences MLflow

**Dossiers appartenant à ce rôle :**

- `spark_jobs/silver_to_gold_*.py`
- `spark_jobs/features_*.py`
- `spark_jobs/train_model*.py`
- `notebooks/ml_*.ipynb`

### R3 — Orchestration, Visualisation, Gouvernance

**Responsable :** à désigner

**Périmètre :**

- DAG Airflow bout en bout (batch quotidien + retraining)
- Dashboard métier Superset (KPI, graphiques, carte)
- Monitoring temps réel Grafana (lag Kafka, nb avions suivis, latence)
- Catalogue de métadonnées DataHub
- Documentation RGPD et sécurité

**Dossiers appartenant à ce rôle :**

- `airflow/dags/`
- `superset/`
- `grafana/`
- `docs/rgpd.md`, `docs/securite.md`

### Fichiers partagés (responsable unique)

Certains fichiers sont modifiés par tout le monde mais ne doivent avoir qu'**un seul responsable** qui applique les changements demandés :

| Fichier | Responsable |
| --- | --- |
| `docker-compose.yml` | R1 (Anas) |
| `requirements.txt` | R1 (Anas) |
| `README.md` | Trinôme (section par rôle) |
| `.gitignore` | R1 (Anas) |

## 3. Stack technique complète

### Environnement de développement

| Composant | Version | Rôle |
| --- | --- | --- |
| Python | 3.11 | Langage principal (compatible PySpark 3.5) |
| venv | natif Python | Isolation des dépendances |
| Git | 2.40+ | Versionnement |
| Docker Desktop | 29.x | Conteneurisation (Kafka, Airflow, etc.) |
| VS Code | dernier | IDE recommandé |

### Dépendances Python (requirements.txt)

| Package | Version | Usage |
| --- | --- | --- |
| pandas | 3.1.2 | Manipulation CSV, exploration |
| pyarrow | 26.0.1 | Lecture/écriture Parquet |
| requests | 2.34.2 | Téléchargement BTS et APIs |
| pyspark | 3.5.3 | Moteur de calcul distribué |
| delta-spark | 3.2.0 | Format lakehouse Delta Lake |
| great-expectations | 0.18+ | Qualité des données |
| mlflow | 2.19+ | Suivi des expériences ML |
| kafka-python | 2.0+ | Producer OpenSky vers Kafka |
| websocket-client | 1.8+ | Connexion WebSocket OpenSky |

### Services Docker

| Service | Image | Port(s) | Rôle |
| --- | --- | --- | --- |
| Kafka | apache/kafka:3.7.0 | 9092, 9094 | Flux temps réel |
| Kafka UI | provectuslabs/kafka-ui:latest | 8080 | Interface topics |
| Spark Master | apache/spark:3.5.3 | 7077, 8081 | Coordonnateur cluster |
| Spark Worker | apache/spark:3.5.3 | — | Exécuteur des jobs |
| Airflow | apache/airflow:2.10 | 8088 | Orchestration |
| Superset | apache/superset:4.1 | 8089 | Dashboard métier |
| Grafana | grafana/grafana:11 | 3000 | Monitoring temps réel |
| Prometheus | prom/prometheus:latest | 9090 | Métriques |

### Architecture retenue : Lambda

Justification écrite dans la section correspondante du cahier des charges officiel. Résumé :

- **Batch path** : BTS CSV → Spark → Delta Bronze/Silver/Gold
- **Speed path** : OpenSky WebSocket → Kafka → Spark Structured Streaming → Delta Bronze/Silver
- **Réconciliation** dans Gold pour alimenter ML + dashboard

### Backend de stockage

**Décision pragmatique :** on démarre en local filesystem (dossier `./data/`) pour accelérer le développement. Un backend S3 (SeaweedFS ou MinIO alternatif) sera ajouté en jour 4-5 si le temps le permet. Delta Lake fonctionne identiquement sur local ou S3, aucun changement de code nécessaire.

## 4. Structure du dépôt Git et conventions

### Arborescence complète

```text
bigdata-vols/                       (racine du projet)
|
|-- venv/                           (env Python local - ignoré par Git)
|-- .gitignore
|-- .env                            (secrets locaux - ignoré par Git)
|-- .env.example                    (template des variables)
|-- README.md                       (documentation projet)
|-- requirements.txt                (dépendances Python)
|-- docker-compose.yml              (services dockerisés)
|
|-- data/                           (ignoré par Git)
|   |-- raw/
|   |   |-- bts/                    (ZIP BTS bruts)
|   |   `-- opensky/                (dumps JSON OpenSky de secours)
|   |-- bronze/
|   |   |-- bts/                    (Parquet filtrés)
|   |   `-- opensky/                (Delta tables stream brut)
|   |-- silver/
|   |   |-- bts_flights/            (Delta nettoyé)
|   |   `-- opensky_states/         (Delta nettoyé)
|   `-- gold/
|       |-- features_ml/            (Delta features prêtes pour ML)
|       |-- kpi_airport/            (agrégats par aéroport)
|       `-- kpi_carrier/            (agrégats par compagnie)
|
|-- scripts/                        (R1)
|   |-- ingest_bts.py
|   |-- ingest_opensky.py
|   |-- explore_bts.py
|   `-- download_opensky_fallback.py
|
|-- spark_jobs/
|   |-- bronze_to_silver_bts.py     (R1)
|   |-- bronze_to_silver_opensky.py (R1)
|   |-- silver_to_gold_features.py  (R2)
|   |-- silver_to_gold_kpi.py       (R2)
|   |-- features_cascade.py         (R2)
|   |-- features_weather.py         (R2)
|   |-- train_model_baseline.py     (R2)
|   `-- train_model_gbt.py          (R2)
|
|-- great_expectations/             (R1)
|   |-- expectations/
|   |   |-- bts_silver_suite.json
|   |   `-- opensky_silver_suite.json
|   `-- checkpoints/
|
|-- mlflow/                         (R2)
|   `-- mlruns/                     (local, ignoré par Git)
|
|-- airflow/                        (R3)
|   |-- Dockerfile
|   |-- dags/
|   |   |-- pipeline_vols_daily.py
|   |   `-- retrain_weekly.py
|   `-- plugins/
|
|-- superset/                       (R3)
|   |-- dashboards/
|   |   `-- vols_dashboard.json
|   `-- init.sql
|
|-- grafana/                        (R3)
|   |-- dashboards/
|   |   |-- kafka_health.json
|   |   `-- stream_realtime.json
|   `-- provisioning/
|
|-- notebooks/                      (exploration libre)
|   |-- ml_eda.ipynb                (R2)
|   `-- features_test.ipynb         (R2)
|
`-- docs/
    |-- rapport.md                  (rapport technique final)
    |-- slides_soutenance.md
    |-- rgpd.md
    |-- securite.md
    `-- plan_demo.md
```

### Conventions de nommage

**Fichiers Python :** `snake_case.py` (ex. `bronze_to_silver_bts.py`)

**Tables Delta :** `snake_case` au pluriel (ex. `bts_flights`, `opensky_states`, `features_ml`)

**Branches Git :** `feat/<lettre-étape>-<description-courte>` (ex. `feat/E-bronze-silver`, `feat/P-airflow-dag`)

**Messages de commit :** en français, préfixés par l'étape :

- `Étape E : implementation lecture Bronze`
- `Étape H : ajout features cascade`
- `Fix : correction schema OpenSky`

**Variables d'environnement :** `MAJUSCULES_AVEC_UNDERSCORES` dans `.env`

### Fichier .env.example (à commiter)

```bash
# OpenSky Network (compte dev gratuit)
OPENSKY_USERNAME=
OPENSKY_PASSWORD=

# Open-Meteo (pas de clé nécessaire)
OPEN_METEO_BASE_URL=https://api.open-meteo.com/v1

# MLflow tracking
MLFLOW_TRACKING_URI=./mlflow/mlruns

# Spark
SPARK_MASTER=spark://localhost:7077
SPARK_DRIVER_MEMORY=4g
```

## 5. Workflow Git pour travailler à trois

### Principes

- **`main` reste toujours propre** : démo lançable depuis main à tout moment
- **Aucun push direct sur `main`** : tout passe par Pull Request + review
- **Une branche = une étape = une journée = une PR**
- **Chacun sur SON dossier** : si vous respectez la répartition, les conflits sont rares
- **Pull avant de commencer** : jamais travailler sur une version périmée

### Workflow quotidien type

**Le matin — Démarrer sa journée :**

```bash
git checkout main
git pull origin main
git checkout -b feat/E-bronze-silver
```

**Pendant la journée — Coder et committer souvent :**

```bash
git add spark_jobs/bronze_to_silver_bts.py
git commit -m "Étape E : lecture Parquet Bronze"

git add spark_jobs/bronze_to_silver_bts.py
git commit -m "Étape E : typage colonnes Silver"
```

**Le soir — Partager son travail :**

```bash
git push origin feat/E-bronze-silver
```

Puis sur GitHub :

1. Cliquer sur la bannière "Compare & pull request"
2. Titre : `Étape E - Bronze vers Silver`
3. Description : expliquer en 3-5 lignes ce qui a été fait
4. Assigner un reviewer parmi le trinôme
5. Attendre l'approbation
6. Cliquer "Merge pull request"

**Le lendemain matin — Récupérer le travail des autres :**

```bash
git checkout main
git pull origin main
```

### Protection de la branche main

Sur GitHub : Settings → Branches → Add branch protection rule

- Branch name pattern : `main`
- Require a pull request before merging : activé
- Require approvals : 1
- Do not allow bypassing the above settings : activé

### Gestion des conflits

Si un conflit apparaît au merge sur GitHub :

**Option 1 — Résoudre directement sur GitHub** (petits conflits) :

- Cliquer "Resolve conflicts"
- Choisir quoi garder dans les blocs `<<<<<<<` `=======` `>>>>>>>`
- Supprimer les marqueurs
- "Mark as resolved" → "Commit merge"

**Option 2 — Résoudre en local** (conflits complexes) :

```bash
git checkout feat/E-bronze-silver
git pull origin main
# Git signale les fichiers en conflit
# VS Code affiche des boutons Accept Current / Accept Incoming / Accept Both
git add fichier_resolu.py
git commit -m "Résolution conflit avec main"
git push origin feat/E-bronze-silver
```

### Règles d'or à respecter

1. Toujours `git pull origin main` avant de créer une branche
2. Ne jamais toucher les fichiers d'un autre rôle sans en parler
3. Ne jamais `git push -f` ou `git push --force` sur main
4. Ne jamais commiter de données, `.env`, clés API, ou ZIP
5. Communiquer sur le groupe WhatsApp/Discord **avant** d'attaquer une étape : "Je prends l'étape H"
6. Garder les branches courtes : ouverture le matin, merge le soir idéalement
7. Si besoin de modifier `requirements.txt` ou `docker-compose.yml`, demander au R1

## 6. Instructions pour utiliser Claude Code

Claude Code est utilisé pour accélérer le développement. Pour qu'il travaille efficacement sur ce projet, chaque membre suit ces règles.

### Installation (une seule fois par poste)

```bash
npm install -g @anthropic-ai/claude-code
```

Puis dans le dossier du projet :

```bash
cd bigdata-vols
claude
```

### Donner le contexte à Claude Code à chaque session

Avant de demander quoi que ce soit, partager le contexte en une phrase :

> "Je travaille sur le projet BigData vols EMSI. Je suis R1 (ingestion/qualité/lakehouse). Lis d'abord `README.md` et la section correspondante de ce cahier des charges, puis attaque l'étape E."

Claude Code lira les fichiers lui-même et comprendra l'architecture.

### Bonnes pratiques avec Claude Code

**À faire :**

- Demander une étape à la fois (pas "fais tout le projet")
- Nommer le fichier à créer ou modifier : "écris `spark_jobs/bronze_to_silver_bts.py` qui…"
- Donner les contraintes : versions, chemins, conventions de nommage
- Lui demander d'exécuter ses propres tests avant de dire "c'est fini"
- Reviewer attentivement avant de commiter (il peut ajouter des dépendances inutiles)

**À éviter :**

- Lui faire modifier des fichiers hors de ton rôle (ex. R1 qui demande des DAG Airflow)
- Le laisser créer du code sans l'éprouver (toujours lancer les scripts)
- Accepter du code sans comprendre : si tu ne saurais pas l'expliquer en soutenance, demande à Claude de t'expliquer

### Prompts types par rôle

**R1 — Exemple de prompt pour l'étape E :**

> "Lis le fichier `scripts/explore_bts.py` et le cahier des charges sur l'étape E. Écris `spark_jobs/bronze_to_silver_bts.py` : il lit les 24 fichiers Parquet de `data/bronze/bts/`, applique les transformations Silver (typage FlightDate en date, CRSDepTime en timestamp propre, suppression des lignes sans Origin/Dest, déduplication sur FlightDate+Flight\_Number\_Reporting\_Airline+Reporting\_Airline), et écrit le résultat en Delta Lake dans `data/silver/bts_flights/` partitionné par Year/Month. Utilise PySpark 3.5.3 et delta-spark 3.2.0. Ajoute un print du nombre de lignes avant/après."

**R2 — Exemple de prompt pour l'étape K :**

> "Lis `spark_jobs/silver_to_gold_features.py`. Écris `spark_jobs/train_model_baseline.py` : charge la table Gold `features_ml`, split train/test 80/20 chronologique (pas aléatoire, les derniers 20% par date), entraîne une LogisticRegression MLlib pour prédire DepDel15, log les paramètres et l'AUC dans MLflow (tracking local `./mlflow/mlruns`). Rapporte AUC-ROC, Precision, Recall, F1."

**R3 — Exemple de prompt pour l'étape P :**

> "Lis `docker-compose.yml` et le script `scripts/ingest_bts.py`. Crée `airflow/dags/pipeline_vols_daily.py` : un DAG quotidien qui télécharge les nouveaux fichiers BTS du mois en cours, les convertit en Parquet Bronze, lance le job Spark bronze\_to\_silver\_bts.py, puis silver\_to\_gold\_features.py. Utilise les opérateurs BashOperator et SparkSubmitOperator d'Airflow 2.10."

### Sécurité avec Claude Code

- **Ne jamais** lui donner les clés API OpenSky en clair dans le chat — toujours via le `.env`
- **Reviewer** chaque commande destructrice qu'il propose (`rm -rf`, `DROP TABLE`, `git reset --hard`)
- **Vérifier** `git status` avant d'accepter un commit qu'il propose
- **Lire** la diff avant chaque push, surtout s'il a touché à `requirements.txt` ou `docker-compose.yml`

## 7. Phase 1 — Fondation (étapes A à D)

### Étape A — Setup environnement et dépôt Git

**Responsable :** Trinôme (chacun sur son poste) · **Durée :** 1 h · **Jour :** J1 · **Prérequis :** aucun

**Objectif :** Chaque membre du trinôme a un environnement de développement fonctionnel et un accès au dépôt partagé.

**Tâches :**

1. Installer Python 3.11 (https://www.python.org/downloads/release/python-3119/)
2. Installer Git et Docker Desktop
3. Anas crée le dépôt GitHub privé `bigdata-vols` et invite les deux coequipiers comme collaborateurs
4. Chacun clone : `git clone <url> bigdata-vols && cd bigdata-vols`
5. Chacun crée son venv : `python -m venv venv && venv\Scripts\activate` (Windows) ou `source venv/bin/activate` (Mac/Linux)
6. Chacun installe : `pip install -r requirements.txt`
7. Chacun configure Git : `git config user.name "Prénom Nom"` et `git config user.email "email@emsi.ma"`
8. Protection de la branche main activée sur GitHub (Settings → Branches)

**Livrable :** dépôt GitHub opérationnel + 3 environnements locaux prêts + branche main protégée

**Critère de validation :** chaque membre peut faire `python scripts/ingest_bts.py --help` sans erreur

---

### Étape B — Ingestion batch BTS vers Parquet Bronze

**Responsable :** R1 · **Durée :** 30 min de code + 30 min de téléchargement · **Jour :** J1 · **Prérequis :** A

**Objectif :** Télécharger 24 mois de données BTS (2023-2024), filtrer les 45 colonnes utiles, convertir en Parquet.

**Tâches :**

1. Écrire `scripts/ingest_bts.py` (téléchargement en parallèle avec 4 workers)
2. Lancer `python scripts/ingest_bts.py`
3. Vérifier le résultat : 24 fichiers dans `data/bronze/bts/`, \~360 Mo total
4. Écrire `scripts/explore_bts.py` pour validation des stats
5. Commiter le script (pas les données)

**Livrable :** `scripts/ingest_bts.py` et `data/bronze/bts/*.parquet` (14M vols)

**Critère de validation :** `python scripts/explore_bts.py` affiche : 24 fichiers, 13.9M vols, période 2023-01-01 → 2024-12-31, taux retard \~20%, top compagnie WN

---

### Étape C — Installation PySpark et Delta Lake local

**Responsable :** Trinôme (chacun) · **Durée :** 30 min · **Jour :** J1 · **Prérequis :** A

**Objectif :** Chaque poste peut lancer un job Spark local qui lit/écrit du Delta Lake.

**Tâches :**

1. Ajouter dans `requirements.txt` : `pyspark==3.5.3` et `delta-spark==3.2.0`
2. `pip install -r requirements.txt`
3. Installer Java 17 (requis par Spark) : https://adoptium.net/temurin/releases/?version=17
4. Vérifier : `java -version` affiche 17.x
5. Définir la variable d'environnement `JAVA_HOME` pointant vers le JDK installé
6. Créer `scripts/test_spark.py` qui lit un Parquet Bronze et affiche 5 lignes
7. Lancer : `python scripts/test_spark.py`

**Livrable :** `scripts/test_spark.py` qui tourne

**Critère de validation :** Spark lit un Parquet et affiche 5 vols sans erreur, logs montrent `SparkSession` créée

---

### Étape D — Exploration et documentation des données

**Responsable :** R1 · **Durée :** 1 h · **Jour :** J1 · **Prérequis :** B

**Objectif :** Documenter les colonnes, les volumes et les patterns observés dans les données pour alimenter le rapport.

**Tâches :**

1. Créer `notebooks/data_exploration.ipynb`
2. Pour chaque colonne clé (DepDelay, Cancelled, Reporting\_Airline, Origin, Dest) : distribution, valeurs manquantes, outliers
3. Analyser le déséquilibre de classes (DepDel15) : \~20% positif, 80% négatif
4. Analyser la saisonnalité : retards par mois, par jour de semaine, par heure
5. Top 10 des pires routes et des pires compagnies
6. Documenter les findings dans `docs/data_dictionary.md`

**Livrable :** `notebooks/data_exploration.ipynb` + `docs/data_dictionary.md`

**Critère de validation :** le notebook tourne de bout en bout, le markdown liste les 45 colonnes avec leur description, type et taux de valeurs manquantes

## 8. Phase 2 — Ingestion batch et stream (étapes E à G)

### Étape E — Pipeline Bronze vers Silver (BTS)

**Responsable :** R1 · **Durée :** 3-4 h · **Jour :** J2 · **Prérequis :** B, C

**Objectif :** Transformer les Parquet Bronze bruts en table Delta Silver propre et typeée.

**Tâches :**

1. Créer `spark_jobs/bronze_to_silver_bts.py`
2. Lire tous les Parquet de `data/bronze/bts/` dans un DataFrame Spark
3. Typer correctement : `FlightDate` en `DateType`, `CRSDepTime` et `CRSArrTime` en `TimestampType` (en combinant avec `FlightDate`), `DepDelay`/`ArrDelay` en `IntegerType`
4. Supprimer les lignes sans `Origin`, `Dest`, `Tail_Number`, ou avec `FlightDate` hors période
5. Dédupliquer sur `(FlightDate, Flight_Number_Reporting_Airline, Reporting_Airline, Origin)`
6. Ajouter les colonnes dérivées : `Weekend` (bool), `TimeOfDay` (Morning/Afternoon/Evening/Night basé sur CRSDepTime), `IsHoliday` (bool US holidays)
7. Écrire en Delta Lake dans `data/silver/bts_flights/` partitionné par `Year` et `Month`
8. Logger le count avant/après, les lignes supprimées, le temps de traitement

**Livrable :** `spark_jobs/bronze_to_silver_bts.py` + `data/silver/bts_flights/` (Delta)

**Critère de validation :** \~13.8M lignes en Silver (perte < 1% après nettoyage), partitions visibles par `ls data/silver/bts_flights/Year=2023/Month=1/`

---

### Étape F — Suites Great Expectations sur Silver

**Responsable :** R1 · **Durée :** 2-3 h · **Jour :** J2 · **Prérequis :** E

**Objectif :** Garantir la qualité des données Silver via des règles automatisées.

**Tâches :**

1. Ajouter dans `requirements.txt` : `great-expectations==0.18.19`
2. Initialiser le projet GE : `great_expectations init` → dossier `great_expectations/`
3. Créer une datasource Spark pointant vers `data/silver/bts_flights/`
4. Définir une suite `bts_silver_suite` avec les expectations :
   - `expect_column_values_to_not_be_null` sur `FlightDate`, `Origin`, `Dest`, `Reporting_Airline`
   - `expect_column_values_to_be_in_set` sur `DepDel15` ∈ {0, 1, null}
   - `expect_column_values_to_be_between` sur `DepDelay` (-100, 2000)
   - `expect_column_values_to_match_regex` sur `Origin` (`^[A-Z]{3}$`)
   - `expect_table_row_count_to_be_between` (10M, 20M)
5. Créer un checkpoint `silver_bts_checkpoint`
6. Lancer le checkpoint : `great_expectations checkpoint run silver_bts_checkpoint`
7. Générer les Data Docs HTML

**Livrable :** `great_expectations/expectations/bts_silver_suite.json` + rapport HTML

**Critère de validation :** le checkpoint passe à 100% (ou échoue sur des cas identifiés et documentés)

---

### Étape G — Docker Kafka + connecteur OpenSky

**Responsable :** R1 · **Durée :** 4-5 h · **Jour :** J3 · **Prérequis :** A

**Objectif :** Avoir un flux temps réel d'avions ADS-B qui alimente Kafka, lisible par Spark Structured Streaming.

**Tâches :**

1. Compléter `docker-compose.yml` avec les services `kafka` et `kafka-ui` (voir stack technique)
2. Lancer : `docker compose up -d kafka kafka-ui`
3. Vérifier sur http://localhost:8080 que le cluster Kafka apparaît
4. Créer le topic : `docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic opensky-states --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1`
5. Créer un compte OpenSky Network (gratuit) → mettre les credentials dans `.env`
6. Écrire `scripts/ingest_opensky.py` : un producer Python qui boucle sur l'endpoint REST `/states/all` toutes les 10 secondes et pousse chaque état avion comme un message JSON dans le topic `opensky-states`
7. Écrire `spark_jobs/bronze_to_silver_opensky.py` : un job Spark Structured Streaming qui lit le topic Kafka et écrit en Delta dans `data/bronze/opensky/` avec un trigger de 30 secondes
8. Lancer le producer dans un terminal, le streaming Spark dans un autre
9. Observer les messages arriver via Kafka UI et dans `data/bronze/opensky/`

**Livrable :** `scripts/ingest_opensky.py` + `spark_jobs/bronze_to_silver_opensky.py` + topic Kafka actif

**Critère de validation :** Kafka UI montre un lag décroissant, `data/bronze/opensky/` grossit de quelques MB par minute, Spark lit sans erreur

## 9. Phase 3 — Analytics et features ML (étapes H à J)

### Étape H — Pipeline Silver vers Gold (features ML)

**Responsable :** R2 · **Durée :** 4-5 h · **Jour :** J3 · **Prérequis :** E

**Objectif :** Construire la table Gold `features_ml` prête pour l'entraînement, avec les features engineered par créneau et route.

**Tâches :**

1. Créer `spark_jobs/silver_to_gold_features.py`
2. Lire `data/silver/bts_flights/`
3. Calculer les features **par vol** :
   - `carrier_delay_rate_30d` : taux de retard moyen de la compagnie sur les 30 jours précédents
   - `route_delay_rate_30d` : taux de retard moyen sur la paire origine-destination sur 30 jours
   - `origin_hourly_load` : nombre de vols au départ de cet aéroport sur le créneau ±1h
   - `previous_flight_delay` : retard du vol précédent du même `Tail_Number` (effet cascade)
   - `tail_cumulative_delay_today` : retard cumulé de l'avion depuis le début de la journée
4. Features temporelles déjà présentes en Silver : `Weekend`, `TimeOfDay`, `IsHoliday`, `DayOfWeek`, `Month`
5. Encoder les catégorielles en `StringIndexer` + `OneHotEncoder` pour les colonnes de petite cardinalité (`Reporting_Airline`), ou target-encoding pour grande cardinalité (`Origin`, `Dest`)
6. Supprimer les vols annulés (ils n'ont pas de `DepDelay`) et garder uniquement les colonnes features + la cible `DepDel15`
7. Écrire en Delta dans `data/gold/features_ml/` partitionné par `Year`

**Livrable :** `spark_jobs/silver_to_gold_features.py` + `data/gold/features_ml/`

**Critère de validation :** la table Gold a \~13M lignes, 25-30 colonnes dont la cible `DepDel15`, aucune valeur `null` dans les features finales

---

### Étape I — Cube analytique Spark SQL

**Responsable :** R2 · **Durée :** 3 h · **Jour :** J3 · **Prérequis :** E

**Objectif :** Produire les tables agrégées Gold qui alimenteront le dashboard Superset.

**Tâches :**

1. Créer `spark_jobs/silver_to_gold_kpi.py`
2. Agrégats à produire :
   - `kpi_carrier_monthly` : par compagnie et mois — nb vols, % retard, retard moyen, nb annulations
   - `kpi_airport_monthly` : par aéroport et mois — nb vols au départ, % retard, retard moyen
   - `kpi_route_monthly` : par route (origine, destination) et mois — nb vols, % retard
   - `kpi_daily` : par jour — total vols, total retards, tendance
   - `kpi_delay_causes` : décomposition des retards par cause (Carrier, Weather, NAS, Security, LateAircraft)
3. Écrire chaque agrégat en Delta dans `data/gold/kpi_*/`
4. Exposer les tables comme vues Spark SQL temporaires pour tests
5. Écrire quelques requêtes SQL de validation dans `notebooks/sql_tests.ipynb`

**Livrable :** `spark_jobs/silver_to_gold_kpi.py` + 5 tables Delta dans `data/gold/`

**Critère de validation :** requête SQL "top 5 pires compagnies par taux de retard en 2024" retourne un résultat cohérent

---

### Étape J — Enrichissement météo via Open-Meteo

**Responsable :** R2 · **Durée :** 3-4 h · **Jour :** J4 · **Prérequis :** E

**Objectif :** Enrichir Silver avec les conditions météo à l'origine et à la destination pour booster le ML.

**Tâches :**

1. Récupérer la liste des top 50 aéroports en volume dans les données Silver
2. Pour chaque aéroport, trouver les coordonnées (via le dataset `OurAirports.csv`)
3. Écrire `scripts/fetch_weather.py` : interroge l'API Open-Meteo Historical pour chaque couple (aéroport, date) — avec cache local pour éviter de re-queryer
4. Variables météo à récupérer : `wind_speed_10m`, `wind_gusts_10m`, `precipitation`, `visibility`, `temperature_2m`, `weather_code`
5. Écrire les données dans `data/bronze/weather/*.parquet` partitionné par aéroport
6. Créer `spark_jobs/join_weather.py` : joint Silver avec météo sur `(Origin, FlightDate, CRSDepTime)` et `(Dest, FlightDate, CRSArrTime)`
7. Réécrire `features_ml` en incluant les 12 nouvelles colonnes météo (6 origine + 6 destination)

**Livrable :** `scripts/fetch_weather.py` + `data/bronze/weather/` + `features_ml` enrichi

**Critère de validation :** la table `features_ml` a maintenant \~40 colonnes, le join météo couvre > 80% des vols sur les top 50 aéroports

## 10. Phase 4 — Machine Learning (étapes K à N)

### Étape K — Préparation du dataset ML

**Responsable :** R2 · **Durée :** 2 h · **Jour :** J4 · **Prérequis :** H, J

**Objectif :** Construire les ensembles train/validation/test à partir de `features_ml`.

**Tâches :**

1. Créer `spark_jobs/prepare_ml_dataset.py`
2. Lire `data/gold/features_ml/`
3. Split **chronologique** (pas aléatoire) :
   - Train : 2023-01-01 → 2024-08-31 (\~11M lignes)
   - Validation : 2024-09-01 → 2024-10-31 (\~1.2M lignes)
   - Test : 2024-11-01 → 2024-12-31 (\~1.2M lignes)
4. Standardiser les features numériques avec `StandardScaler`
5. Assembler les features avec `VectorAssembler`
6. Équilibrer les classes dans train (`DepDel15=1` est minoritaire) : soit pondérer avec `classWeight`, soit sous-échantillonner la classe majoritaire
7. Sauvegarder les 3 datasets en Delta : `data/gold/ml_train/`, `ml_val/`, `ml_test/`

**Livrable :** 3 tables Delta prêtes pour l'entraînement

**Critère de validation :** chaque table a la bonne période, les features sont assemblées en colonne `features` (VectorUDT), la cible est en colonne `label`

---

### Étape L — Modèles baseline (LR + RF)

**Responsable :** R2 · **Durée :** 3 h · **Jour :** J4 · **Prérequis :** K

**Objectif :** Avoir deux modèles baseline pour comparer : Logistic Regression et Random Forest.

**Tâches :**

1. Créer `spark_jobs/train_model_baseline.py`
2. Charger `ml_train` et `ml_val`
3. Entraîner une `LogisticRegression` MLlib (maxIter=100, regParam=0.01)
4. Entraîner un `RandomForestClassifier` MLlib (numTrees=50, maxDepth=10)
5. Évaluer sur validation : AUC-ROC, PR-AUC, Precision, Recall, F1 (via `BinaryClassificationEvaluator` et `MulticlassClassificationEvaluator`)
6. Logger dans MLflow (tracking local) : paramètres, métriques, feature importance
7. Sauvegarder les modèles dans `models/baseline_lr/` et `models/baseline_rf/`

**Livrable :** 2 modèles entraînés + 2 runs MLflow

**Critère de validation :** AUC-ROC > 0.70 sur validation pour les deux modèles, métriques logées dans MLflow UI (http://localhost:5000)

---

### Étape M — Modèle GBT + tuning

**Responsable :** R2 · **Durée :** 4 h · **Jour :** J5 · **Prérequis :** L

**Objectif :** Entraîner un Gradient Boosted Trees avec hyperparameter tuning et le sélectionner comme modèle final.

**Tâches :**

1. Créer `spark_jobs/train_model_gbt.py`
2. Entraîner un `GBTClassifier` MLlib avec un `CrossValidator` sur une `ParamGridBuilder` :
   - `maxDepth` ∈ {5, 8, 10}
   - `maxIter` ∈ {20, 50, 100}
   - `stepSize` ∈ {0.05, 0.1}
3. 3-fold cross validation sur le train
4. Évaluer le meilleur modèle sur `ml_val` puis `ml_test`
5. Générer la feature importance et la matrice de confusion
6. Logger tout dans MLflow
7. Enregistrer le modèle dans MLflow Model Registry sous le nom `vols_delay_predictor` avec le tag `staging`

**Livrable :** `spark_jobs/train_model_gbt.py` + modèle GBT sauvegardé + run MLflow complet

**Critère de validation :** AUC-ROC > 0.78 sur test, matrice de confusion cohérente, modèle enregistré dans MLflow

---

### Étape N — Prédiction sur nouveaux vols

**Responsable :** R2 · **Durée :** 2 h · **Jour :** J5 · **Prérequis :** M

**Objectif :** Avoir un script de scoring qui charge le modèle et prédit sur les vols à venir dans les 2 prochaines heures.

**Tâches :**

1. Créer `spark_jobs/predict_upcoming_flights.py`
2. Charger le modèle depuis MLflow : `mlflow.spark.load_model("models:/vols_delay_predictor/staging")`
3. Charger les vols prévus dans les 2 prochaines heures (depuis `features_ml` filtré)
4. Produire les prédictions avec probabilités
5. Écrire le résultat dans `data/gold/predictions_live/` partitionné par date
6. Ajouter une table de métriques de drift : si la distribution des features change, logger un warning

**Livrable :** `spark_jobs/predict_upcoming_flights.py` + table `predictions_live`

**Critère de validation :** le script produit une sortie avec colonnes `(flight_id, predicted_delay_proba, predicted_label)`

## 11. Phase 5 — Orchestration et visualisation (étapes O à T)

### Étape O — Docker Airflow + Postgres

**Responsable :** R3 · **Durée :** 3 h · **Jour :** J5 · **Prérequis :** A

**Objectif :** Avoir Airflow fonctionnel en local, prêt à recevoir des DAGs.

**Tâches :**

1. Compléter `docker-compose.yml` avec les services `airflow-webserver`, `airflow-scheduler`, `airflow-init`, `postgres` (base métadonnées Airflow)
2. Monter `./airflow/dags` dans le conteneur
3. Créer `airflow/Dockerfile` qui ajoute les dépendances : `pyspark`, `delta-spark`, `requests`
4. Lancer : `docker compose up -d airflow-init` puis `docker compose up -d airflow-webserver airflow-scheduler`
5. Vérifier sur http://localhost:8088 (login admin/admin)
6. Créer une connection Spark dans l'UI Airflow : Admin → Connections

**Livrable :** Airflow accessible sur http://localhost:8088

**Critère de validation :** l'UI Airflow répond, aucun DAG en erreur, scheduler sans erreur dans les logs

---

### Étape P — DAG orchestrateur bout en bout

**Responsable :** R3 · **Durée :** 4-5 h · **Jour :** J6 · **Prérequis :** O, E, H, I, M

**Objectif :** Un DAG qui exécute toute la chaîne batch quotidiennement.

**Tâches :**

1. Créer `airflow/dags/pipeline_vols_daily.py`
2. Tâches du DAG (dans l'ordre) :
   - `download_bts` : BashOperator qui appelle `scripts/ingest_bts.py` pour le mois en cours
   - `bronze_to_silver_bts` : SparkSubmitOperator sur `spark_jobs/bronze_to_silver_bts.py`
   - `validate_silver_ge` : BashOperator qui lance le checkpoint Great Expectations
   - `silver_to_gold_features` : SparkSubmitOperator
   - `silver_to_gold_kpi` : SparkSubmitOperator
   - `predict_upcoming` : SparkSubmitOperator sur `predict_upcoming_flights.py`
3. Schedule : `@daily` à 03:00
4. Alerting en cas d'échec : email via SMTP (optionnel) ou juste log + flag dans l'UI
5. Créer un second DAG `airflow/dags/retrain_weekly.py` qui relance `train_model_gbt.py` chaque dimanche

**Livrable :** 2 DAGs visibles dans l'UI Airflow

**Critère de validation :** déclencher le DAG manuellement → toutes les tâches passent au vert

---

### Étape Q — Docker Superset + connexion aux données Gold

**Responsable :** R3 · **Durée :** 2-3 h · **Jour :** J6 · **Prérequis :** A, I

**Objectif :** Superset fonctionne et peut lire les tables Gold.

**Tâches :**

1. Compléter `docker-compose.yml` avec `superset` et `superset-init`
2. Lancer Superset : `docker compose up -d superset`
3. Ajouter un connecteur Delta Lake ou Trino/Presto (Superset ne lit pas Delta nativement — options : exposer Gold via Trino, ou pré-agréger en Postgres/MySQL que Superset interroge)
4. Alternative simple : écrire un script `spark_jobs/export_gold_to_postgres.py` qui écrit les tables Gold dans un Postgres accessible par Superset
5. Configurer la datasource Postgres dans Superset

**Livrable :** Superset opérationnel sur http://localhost:8089 avec les tables Gold visibles

**Critère de validation :** une query SQL depuis Superset retourne des résultats de la table `kpi_carrier_monthly`

---

### Étape R — Dashboard métier Superset

**Responsable :** R3 · **Durée :** 3-4 h · **Jour :** J6 · **Prérequis :** Q

**Objectif :** Un dashboard visuel de 6-8 graphiques pour présenter les retards.

**Tâches :**

1. Créer le dashboard `Suivi des retards vols`
2. Graphiques à inclure :
   - Big number : nombre total de vols et % de retard global
   - Line chart : évolution mensuelle du % de retard sur 2 ans
   - Bar chart : top 10 compagnies par taux de retard
   - Bar chart : top 10 aéroports par retard moyen
   - Pie chart : décomposition par cause de retard (Carrier, Weather, NAS, Security, LateAircraft)
   - Heatmap : retard moyen par jour de semaine × heure du jour
   - Table : dernières prédictions live avec probabilité de retard
   - Carte USA : retard moyen par état
3. Ajouter des filtres : année, mois, compagnie
4. Exporter le dashboard en JSON : `superset/dashboards/vols_dashboard.json`

**Livrable :** dashboard Superset + export JSON commité

**Critère de validation :** 8 graphiques fonctionnels, filtres réactifs, chargement < 5 secondes

---

### Étape S — Docker Grafana + Prometheus

**Responsable :** R3 · **Durée :** 2 h · **Jour :** J6 · **Prérequis :** G

**Objectif :** Grafana connecté à Prometheus, prêt à afficher des métriques temps réel.

**Tâches :**

1. Compléter `docker-compose.yml` avec `grafana` et `prometheus`
2. Configurer Prometheus pour scraper :
   - les métriques JMX de Kafka (via `kafka-exporter`)
   - les métriques Spark (via le driver UI)
   - un endpoint custom exposé par le producer OpenSky (nombre de messages/sec)
3. Importer Grafana via `docker compose up -d grafana prometheus`
4. Configurer la datasource Prometheus dans Grafana

**Livrable :** Grafana sur http://localhost:3000 avec datasource Prometheus

**Critère de validation :** Grafana affiche les métriques Kafka (lag, messages/sec)

---

### Étape T — Dashboard monitoring temps réel Grafana

**Responsable :** R3 · **Durée :** 2-3 h · **Jour :** J6 · **Prérequis :** S

**Objectif :** Un dashboard Grafana qui montre la santé du pipeline temps réel.

**Tâches :**

1. Créer le dashboard `Pipeline Temps Réel`
2. Panels à inclure :
   - Gauge : nombre d'avions suivis actuellement par OpenSky
   - Line chart : messages Kafka par seconde sur le dernier heure
   - Line chart : consumer lag Spark Streaming
   - Bar chart : nombre d'erreurs API OpenSky par minute
   - Stat panel : timestamp du dernier message reçu
3. Alertes Grafana : si pas de message depuis 5 min → notification (email ou log)
4. Exporter en JSON : `grafana/dashboards/stream_realtime.json`

**Livrable :** dashboard Grafana + export JSON

**Critère de validation :** les panels se mettent à jour en temps réel (toutes les 10s) quand le producer OpenSky tourne

## 12. Phase 6 — Gouvernance et livrables (étapes U à Z)

### Étape U — Catalogue de métadonnées (DataHub ou alternative légère)

**Responsable :** R3 · **Durée :** 3 h · **Jour :** J7 · **Prérequis :** E, H, I

**Objectif :** Documenter chaque table Delta (Bronze, Silver, Gold) avec propriétaire, description, schéma, lignage.

**Tâches :**

1. Option A (complète) : déployer DataHub via `docker-compose` — lourd mais spectaculaire
2. Option B (légère, recommandée vu le temps) : créer `docs/data_catalog.md` avec un tableau par table :
   - Nom, chemin, propriétaire (R1/R2/R3), description, nombre de colonnes, lignage (de quelle table vient-elle)
3. Compléter chaque table Delta avec des commentaires via `ALTER TABLE ... SET TBLPROPERTIES` en Spark SQL
4. Générer un diagramme de lignage (Mermaid dans le markdown) : Bronze → Silver → Gold

**Livrable :** `docs/data_catalog.md` avec 10 tables documentées + diagramme de lignage

**Critère de validation :** chaque table Delta a une entrée complète dans le catalogue

---

### Étape V — Documentation RGPD et sécurité

**Responsable :** R3 · **Durée :** 2 h · **Jour :** J7 · **Prérequis :** aucun (peut démarrer en parallèle)

**Objectif :** Produire les 2 documents RGPD et sécurité exigés par le cahier des charges.

**Tâches :**

1. `docs/rgpd.md` doit contenir :
   - Inventaire des données personnelles (ici : très limité — Tail\_Number des jets privés identifiables)
   - Base légale du traitement : intérêt légitime académique
   - Durée de rétention : 90 jours Bronze, agrégats indefinis
   - Mesures de pseudonymisation : hash des call-signs sensibles dès Silver
   - Droits des personnes concernées : accès, rectification, suppression (procédure)
2. `docs/securite.md` doit contenir :
   - Secrets dans `.env` non commité
   - Authentification Kafka SASL
   - RBAC Superset (3 rôles)
   - Chiffrement en transit (TLS) et au repos (chiffrement volume MinIO si utilisé)
   - Protection de la branche main sur GitHub

**Livrable :** 2 documents markdown détaillés

**Critère de validation :** chaque mesure annoncée est effectivement implémentée ou planée

---

### Étape W — README complet + instructions reproductibles

**Responsable :** Trinôme · **Durée :** 2 h · **Jour :** J7 · **Prérequis :** toutes les étapes techniques terminées

**Objectif :** Un `README.md` qui permet à n'importe qui (jury inclus) de lancer le projet sans aide.

**Tâches :**

1. Compléter `README.md` avec les sections :
   - Présentation du projet (3 paragraphes)
   - Architecture (diagramme Mermaid)
   - Stack technique (versions)
   - Prérequis (Python 3.11, Docker, Java 17)
   - Installation pas à pas
   - Commandes de démonstration (docker compose up, scripts à lancer, URLs des UIs)
   - Résultats ML (AUC-ROC, feature importance)
   - Captures d'écran des dashboards
   - Auteurs
2. Chaque membre relit sa section
3. Tester le README sur un poste vierge (VM ou poste d'un ami) — si possible

**Livrable :** `README.md` complet

**Critère de validation :** une personne qui n'a jamais vu le projet peut le faire tourner en moins de 30 minutes en suivant uniquement le README

---

### Étape X — Rapport technique (15-20 pages)

**Responsable :** Trinôme (R1, R2, R3 chacun rédige sa partie) · **Durée :** 6 h · **Jour :** J7-J8 · **Prérequis :** toutes les étapes

**Objectif :** Produire `docs/rapport.md` (puis conversion PDF).

**Tâches — structure imposée :**

1. Introduction et problématique (1 page)
2. Architecture et justification Lambda (2 pages) — R1
3. Choix techniques et stack (1 page) — R1
4. Pipeline d'ingestion batch et stream (2 pages) — R1
5. Couche Silver et qualité des données (1 page) — R1
6. Couche Gold et features engineering (2 pages) — R2
7. Modèles ML, métriques, feature importance (3 pages) — R2
8. Orchestration Airflow et monitoring (1 page) — R3
9. Visualisation Superset et Grafana (1 page) — R3
10. Gouvernance et RGPD (1 page) — R3
11. Limites et améliorations possibles (1 page) — Trinôme
12. Conclusion (1 page) — Trinôme

**Livrable :** `docs/rapport.md` + conversion PDF (via Pandoc ou outil similaire)

**Critère de validation :** 15-20 pages, chaque figure/graphique est légendée, les résultats ML sont chiffrés

---

### Étape Y — Slides de soutenance (10-15 slides)

**Responsable :** Trinôme · **Durée :** 3 h · **Jour :** J8 · **Prérequis :** X

**Objectif :** Un support de présentation visuel pour la soutenance.

**Tâches — structure :**

1. Slide 1 : titre, auteurs, date
2. Slide 2 : problématique et enjeux (3 bullets)
3. Slide 3 : architecture Lambda (diagramme)
4. Slide 4 : stack technique (logos)
5. Slides 5-6 : démo pipeline batch (captures Airflow + Silver + Gold)
6. Slides 7-8 : démo pipeline stream (Kafka UI + Grafana)
7. Slide 9 : feature engineering (schéma)
8. Slide 10 : résultats ML (tableau + AUC)
9. Slide 11 : dashboard Superset (capture)
10. Slide 12 : démo live (live demo)
11. Slide 13 : gouvernance et RGPD
12. Slide 14 : limites et perspectives
13. Slide 15 : questions

**Livrable :** slides au format PowerPoint ou PDF

**Critère de validation :** support de 10-15 slides, visuel, pas de pavé de texte

---

### Étape Z — Répétition démo + plan B + corrections

**Responsable :** Trinôme · **Durée :** 4 h · **Jour :** J8 · **Prérequis :** tout

**Objectif :** Être prêts pour la soutenance, avec plan B en cas de panne.

**Tâches :**

1. Lancer `docker compose up -d` à blanc sur une machine propre pour vérifier que tout démarre
2. Scripter l'ordre précis de la démo (dans `docs/plan_demo.md`)
3. Enregistrer une vidéo de la démo complète (OBS Studio ou Loom) comme plan B si crash en live
4. Préparer des captures d'écran de chaque étape dans un slide de secours
5. Répéter 2 fois la présentation à 3 — chronométrer, viser 20 min + 10 min de questions
6. Anticiper les questions du jury : *pourquoi Lambda ? Pourquoi GBT plutot que XGBoost ? Comment vous traitez les vols en code-share ? Quelle est la latence de votre stream ?*
7. Vérifier que le lien GitHub du projet est accessible

**Livrable :** démo répétée + vidéo backup + `docs/plan_demo.md`

**Critère de validation :** la démo passe 2 fois sans accroc, l'équipe sait répondre aux questions prévues

## 13. Planning jour par jour

| Jour | Date | R1 (Anas) | R2 | R3 |
| --- | --- | --- | --- | --- |
| **J1** | Sam 6 déc | A, B, C, D | A, C | A, C |
| **J2** | Dim 7 déc | E, F | Préparation env ML | Préparation env Docker |
| **J3** | Lun 8 déc | G | H, I | Plan dashboard |
| **J4** | Mar 9 déc | Support R2 sur Silver | J, K, L | O (setup Airflow) |
| **J5** | Mer 10 déc | Support R3 | M, N | P (DAG) |
| **J6** | Jeu 11 déc | Support quality | Finalise ML | Q, R, S, T |
| **J7** | Ven 12 déc | U, V, W (section R1) | W (section R2) + X section 6-7 | W (section R3) + X section 8-10 |
| **J8** | Sam 13 déc | Y, Z à trois | Y, Z à trois | Y, Z à trois |

### Points de synchro

- **Chaque jour 09h00** : stand-up de 15 min (hier, aujourd'hui, blocages)
- **Chaque jour 18h00** : point rapide + merge des PR du jour
- **Mi-parcours J4 soir** : revue d'ensemble + ajustements
- **J7 soir** : revue du rapport entre les 3 membres
- **J8 11h** : dernière répétition démo

### Priorisation si retard

En cas de retard important sur certaines étapes, voici l'ordre de **priorité décroissante** :

1. Les étapes B, E, H, M (le "squelette" batch + ML — obligatoire pour passer)
2. Les étapes R, P (dashboard + orchestration — critique pour la démo)
3. Les étapes F, I, J (qualité + cube + météo — impact fort sur la note)
4. Les étapes G, S, T (stream temps réel — spectaculaire mais sacrifiable)
5. Les étapes U, V (gouvernance — peut être résumé à l'oral)

**Règle de survie :** mieux vaut un projet terminé avec moins de features qu'un projet ambitieux qui plante en démo.

## 14. Risques identifiés et plans B

| Risque | Probabilité | Impact | Plan B |
| --- | --- | --- | --- |
| API OpenSky indisponible / rate limit atteint | Moyenne | Fort | Réutiliser un dump JSON enregistré à l'avance (étape G prévoit `scripts/download_opensky_fallback.py`) |
| Docker images MinIO ou autres bloquées sur Hub | Haute (déjà observé) | Fort | Rester en lakehouse local, pas de S3. Delta Lake fonctionne sans S3 |
| Spark OOM sur machine 8 Go RAM | Moyenne | Fort | Réduire la fenêtre historique à 12 mois au lieu de 24. Augmenter `SPARK_DRIVER_MEMORY` à 6g |
| AUC du modèle GBT < 0.75 | Faible | Moyen | Pas grave académiquement, bien justifier dans le rapport (données très bruitées, variance irréductible) |
| Conflit Git destructeur sur main | Faible | Très fort | Protection branche + PR obligatoire = prévention. En cas de pb : `git reflog` pour remonter l'historique |
| Panne de la démo live le jour J | Moyenne | Très fort | Vidéo enregistrée en backup + captures d'écran dans slides |
| Durée serrée (8 jours) — une étape prend 2x le temps | Haute | Moyen | Appliquer la priorisation (voir section 13), sacrifier le stream temps réel si nécessaire |
| Membre du trinôme indisponible 1 jour | Moyenne | Moyen | Reprépartition des tâches le jour même via le stand-up |
| Great Expectations trop complexe à configurer | Faible | Faible | Remplacer par des checks Spark SQL simples + export CSV |
| Erreurs de typage Spark lors du Bronze→Silver | Moyenne | Moyen | Casting défensif avec `try_cast`, logger les lignes rejetées |
| GitHub repo accidentellement public | Faible | Moyen | Verifier setting "Private" au moment du push initial |

### Procedures d'urgence

**Si `main` est cassé :**

1. `git log --oneline -20` pour identifier le commit fautif
2. Annoncer sur WhatsApp : "Freeze sur main, je corrige"
3. Créer une branche `hotfix/<description>` depuis le dernier commit sain
4. Fix + PR urgente + review rapide

**Si Docker refuse de pull :**

1. `docker login`
2. Si échec persistant, utiliser des images alternatives (cf section 3)
3. En dernier recours : développer sans Docker, tout en Python local

**Si Spark OOM :**

1. `spark.conf.set("spark.sql.shuffle.partitions", "8")` pour réduire la parallélisation
2. Traiter mois par mois au lieu de tout d'un coup
3. Augmenter `driver.memory` à 6-8g

## 15. Checklist finale avant soutenance

### Code et dépôt

- [ ] Le dépôt GitHub est accessible aux 3 membres et au jury (lien partagé dans le rapport)
- [ ] Le `README.md` est à jour avec toutes les commandes de setup
- [ ] Le `requirements.txt` liste toutes les dépendances avec versions épinglées
- [ ] Le `docker-compose.yml` fonctionne sur une machine neuve
- [ ] Le `.env.example` contient toutes les variables nécessaires (avec valeurs factices)
- [ ] Aucun secret ne figure dans le code commité (`.env` est dans `.gitignore`)
- [ ] La branche `main` est propre, pas de WIP
- [ ] La fiche de contribution individuelle (qui a fait quoi) est prête

### Données et pipeline

- [ ] Script d'ingestion BTS fonctionne et produit les 24 fichiers Parquet
- [ ] Pipeline Bronze → Silver passe sans erreur, Delta Lake écrit
- [ ] Suites Great Expectations tournent et passent
- [ ] Pipeline Silver → Gold fonctionne, 5 tables agrégées visibles
- [ ] Pipeline stream OpenSky fonctionne (ou dump de secours prêt)
- [ ] Les 3 datasets ML (train/val/test) sont prêts

### Machine Learning

- [ ] Le modèle GBT final est entraîné et sauvegardé
- [ ] MLflow tracking contient au moins 5 runs comparés
- [ ] AUC-ROC > 0.75 sur le test
- [ ] La feature importance est documentée
- [ ] Le script de scoring sur nouveaux vols fonctionne

### Orchestration et dashboards

- [ ] Le DAG Airflow principal se déclenche et toutes les tâches passent au vert
- [ ] Le dashboard Superset affiche 8 graphiques fonctionnels
- [ ] Le dashboard Grafana affiche les métriques temps réel
- [ ] Les URLs d'accès sont documentées dans le README

### Documentation

- [ ] Le rapport technique fait 15-20 pages
- [ ] Les slides font 10-15 diapositives
- [ ] Le catalogue de données `docs/data_catalog.md` existe
- [ ] Les documents RGPD et sécurité existent
- [ ] Le plan de démo `docs/plan_demo.md` est écrit et répété

### Démo

- [ ] La démo a été répétée au moins 2 fois
- [ ] La vidéo de backup est enregistrée et sauvegardée sur Google Drive
- [ ] Les captures d'écran de secours sont dans un slide de réserve
- [ ] Chaque membre sait présenter sa partie
- [ ] Le trinôme a préparé les réponses aux 10 questions probables du jury
- [ ] Le poste de démo a été redémarré à blanc pour vérifier que tout remonte proprement

### Le jour J

- [ ] Arriver 30 min en avance pour setup
- [ ] Lancer `docker compose up -d` et attendre que tout soit healthy
- [ ] Tester chaque URL (Airflow, Superset, Grafana, MLflow)
- [ ] Préparer 2 terminaux ouverts (un pour les commandes live, un pour les logs)
- [ ] Avoir le lien GitHub prêt à être partagé au jury

---

**Bonne chance au trinôme !** Ce cahier est un document vivant — éditez-le au fur et à mesure, cochez les cases, ajustez les estimations si l'une d'elles dérape, commentez les sections où vous bloquez.
