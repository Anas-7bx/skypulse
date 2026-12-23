# AVANCEMENT — SkyPulse (reprise locale sur macOS)

Dernière mise à jour : 2026-12-23

## Contexte
- Fork cloné : https://github.com/ILyas394/skypulse.git, branche `main` (commit `e885aba`), dans `~/Desktop/Projet Big Data`.
- Mode : Spark sur le Mac (`local[*]`), services dans Docker ; `LAKE_PATH=s3a://lakehouse` (MinIO) depuis l’étape 10 (avant : `data`).
- Étapes 2 à 4 faites sur 3 mois (2024-08, 2024-10, 2024-12) ; depuis le 22/12 : **24 mois** (2023-01 → 2024-12).

## Étape 1 — Environnement ✅
| Élément | État |
|---|---|
| Python | 3.11.18 (Homebrew `python@3.11`), venv dans `venv/` (ignoré par git) |
| Java | OpenJDK 17.0.21.1 (Homebrew `openjdk@17`) |
| JAVA_HOME | `/opt/homebrew/opt/openjdk@17`, ajouté à `~/.zshrc` avec le `PATH` (sans sudo) |
| Dépendances | `pip install -r requirements.txt` OK (pyspark 3.5.3, delta-spark 3.2.0, GX 1.25.0, xgboost 3.2.0, mlflow 3.18.2) |
| libomp | installé via `brew install libomp` (requis par XGBoost sur macOS) |
| `.env` | créé, `chmod 600`, ignoré par git : `LAKE_PATH=data`, `SPARK_DRIVER_MEMORY=4g`, `OPENSKY_PSEUDO_SEL` (token_urlsafe(24)) |
| Docker | démon actif (29.9.2), stack pas encore lancée |

Vérification `scripts/verifier_environnement.py` : écriture et relecture Delta OK (`data/_tests/environnement`).
Il échoue ensuite sur `data/bronze/bts` absent, ce qui est normal avant l'ingestion.

### Problèmes rencontrés
1. `git clone … .` refusé, car le dossier contenait `.claude/settings.local.json`. Contourné avec `git init` + `remote add` + `fetch` + `checkout main` (même résultat qu'un clone).
2. XGBoost : `Library not loaded: libomp.dylib`. Corrigé avec `brew install libomp`.

## Étape 2 — Pipeline batch sur 3 mois ✅ (chiffres identiques au test précédent)
| Étape | Obtenu | Attendu |
|---|---|---|
| ingest_bts | 619 025 + 615 497 + 590 581 = **1 825 103** vols | ~1,82 M ✅ |
| bronze→silver | 0,35 % / 0,38 % / 0,11 % supprimées (sans immatriculation) → 1 820 010 | 0,1-0,4 % ✅ |
| validate_silver | 11/12 OK, seul `expect_table_row_count_to_be_between` échoue (1 820 010 vs 13,9 M) | ✅ normal |
| gold KPI | B6 27,0 %, F9 25,8 %, NK 24,3 % (puis AA 23,4 %, G4 22,9 %) | ✅ |
| gold features | 1 801 954 lignes, 19,4 % retards, 61 068 nulls ×6 colonnes (exit 1) | ✅ |

Journaux : `logs/etape2_*.log` (ignorés par git).

## Étape 3 — Analyse des 61 068 nulls ✅
- Les nulls sont **exactement** les vols du 1er de chaque mois chargé : 21 284 (01/08) + 18 071 (01/10) + 21 713 (01/12).
- Cause : `taux_30j` → `global_30d = s30/n30` avec une fenêtre J-30..J-1 vide (mois précédent non chargé) → 0/0 = NULL,
  propagé aux 4 taux 30 j (lissage vers le global) puis aux 2 taux 3 h (lissage vers les taux 30 j).
- Biais caché : du 2 au 30 du mois, la « fenêtre 30 j » ne contient que 1 à 29 jours d'historique.
- Bloquant pour `prepare_ml_dataset.py` (VectorAssembler refuse les nulls).
- Options : A) charger les mois précédents (aucun code modifié) ; B) filtrer ; C) imputer.
- **Choix : A**, en chargeant les 24 mois complets (voir étape 5). Seul 2023-01 restera sans historique.

## Étape 4 — Météo limitée aux dates chargées ✅
- Option ajoutée : `python scripts/fetch_weather.py --dates-bronze` (diff : `git diff scripts/fetch_weather.py`).
  Période = min/max FlightDate de Bronze ± 1 jour. Mode normal inchangé ; un fichier existant n'est réutilisé
  que s'il couvre la période demandée.
- Lancé sur 3 mois : période 2024-07-31 → 2025-01-01, 50 aéroports × 3 720 h, 0 % de valeurs vides
  (`data/bronze/weather/*.parquet`, journal `logs/etape4_weather.log`).

## Étape 5 — Passage aux 24 mois ✅
- Données fournies : `~/Downloads/bts_bronze_2023_2024.zip`, 24 Parquet Bronze, **13 926 960 vols**.
  Même schéma que le Bronze actuel ; 2024-08/10/12 identiques ligne pour ligne.
- 21 mois copiés dans `data/bronze/bts` (24 fichiers, 363 Mo). Les deux copies du zip à la racine ont été supprimées.
- Journaux : `logs/etape24m_*.log`.

| Étape | Résultat |
|---|---|
| bronze→silver | 13 926 960 → **13 891 322** (35 638 sans immatriculation, 0,26 %), 2,4 min |
| validate_silver | **SUCCÈS 12/12** (test de volume OK : 13 891 322) |
| gold KPI | 6 tables, 0,5 min |
| gold features | **13 727 115** vols, 20,6 % de retards, plus de nulls bloquants (exit 0) |
| météo `--dates-bronze` | 50 aéroports × 17 592 h, 0 % de vides |

## Étape 6 — Chaîne ML ✅
- Découpage : train 2023-01-02 → 2024-08-31 (11 379 574 vols), val 2024-09/10, test 2024-11/12. 34 features.
- XGBoost `--meteo --device cpu` : 6 essais en 12,3 min ; retenu max_depth 10, min_child_weight 100, 299 arbres.

| Jeu | AUC-ROC | PR-AUC | Précision | Rappel | F1 (seuil 0,61) |
|---|---|---|---|---|---|
| val | 0,8287 | 0,6481 | 0,684 | 0,508 | 0,583 |
| **test** | **0,8394** | 0,6959 | 0,679 | 0,561 | **0,615** |

→ identique à la référence (AUC 0,840 / F1 0,615).
- `register_model` : OutOfMemoryError avec 4 Go → relancé avec **`SPARK_DRIVER_MEMORY=6g`** (mis dans `.env`).
  Modèle `vols_delay_predictor` v1, alias `staging`.
- `predict_upcoming_flights --maintenant "2024-12-20 14:00"` : 1 132 vols, 958 bien classés (85 %), 90 retards prédits / 202 réels.
- Journaux : `logs/etape6_*.log`.

## Étape 7 — Stack Docker ✅
- `.env` complété (18 variables : MinIO, Kafka, Airflow + Fernet/JWT, Superset, Postgres Gold, Grafana),
  mots de passe aléatoires, `chmod 600`.
- Problème : `superset-db` sortait en erreur 126 (`init-db.sh: bad interpreter: Permission denied`).
  Cause : les scripts sont en `100644` dans git (dépôt préparé sous Windows). Corrigé par
  `chmod +x airflow/init.sh superset/init.sh superset/init-db.sh` (changement de mode visible dans `git diff`),
  puis volume `skypulse_superset_db` recréé.
- Tous les services sont *healthy* : minio, kafka, superset(+db), prometheus, grafana, kafka-exporter, airflow (db, apiserver, scheduler, dag-processor).

| Interface | URL |
|---|---|
| Superset (dashboard) | http://127.0.0.1:8089/superset/dashboard/suivi-retards-vols/ |
| Airflow | http://127.0.0.1:8088 |
| Grafana | http://127.0.0.1:3000 |
| Console MinIO | http://127.0.0.1:9001 |
| Prometheus | http://127.0.0.1:9090 |

Identifiants : utilisateur `admin` (ou `skypulse` pour MinIO), mots de passe dans `.env`.

## Étape 8 — Publication ✅
- `export_gold_to_postgres.py` : 8 tables (KPI, `predictions_live`, `drift_metrics`), comptes vérifiés.
- Dashboard Superset importé ; `roles.py` : rôles Analyste/Lecteur + comptes `analyste`/`lecteur`, contrôles OK.
- `upload_bronze_minio.py` : 24 fichiers dans `lakehouse/bronze/bts/`.
- Journaux : `logs/etape7_*.log`, `logs/etape8_*.log`.

## Étape 9 — Flux temps réel OpenSky ✅
- Client API OpenSky créé ; `OPENSKY_CLIENT_ID` / `OPENSKY_CLIENT_SECRET` ajoutés à `.env` (depuis `credentials.json`).
- Test `--zone test --tours 1` : 312 avions, 0 erreur Kafka.
- En continu depuis le 22/12 19:12 : `scripts/ingest_opensky.py` (États-Unis, toutes les 90 s, ~7 000 avions/tour,
  4 crédits/appel sur 4 000/jour) et `spark_jobs/bronze_to_silver_opensky.py` (lots de 30 s → `bronze/opensky`, `silver/opensky_states`).
- Prometheus : les 5 cibles sont `up` (kafka, opensky_producer, spark_driver, spark_streaming, prometheus).
- Journaux : `logs/opensky_producer.log`, `logs/opensky_streaming.log`.

## Étape 10 — Chaîne complète sur MinIO ✅
- `.env` : **`LAKE_PATH=s3a://lakehouse`** (avant : `data`). Les anciennes tables locales restent dans `data/`.
- `upload_bronze_minio.py` envoie aussi `bronze/weather` (51 fichiers), nécessaire à `join_weather.py` en mode MinIO.
- `test_minio.py` OK, puis chaîne silver → validate → kpi → features → join_weather → prepare → train → register
  → predict → export en **18,5 min** (19:29 → 19:47), journaux `logs/etape11_*.log`.
- Résultats identiques au local : Silver 13 891 322, validation SUCCÈS, Gold features 13 727 115 (20,6 % de retards).
- XGBoost test : AUC 0,8397, F1 0,615 (545 arbres) → `vols_delay_predictor` **v2**, alias `staging`.
- Export Postgres : 8 tables, mêmes comptes qu'à l'étape 8.
- MinIO `lakehouse/` : bronze (bts, weather, opensky) 377 Mo, silver 515 Mo, gold 2,6 Go (13 tables).
- Streaming OpenSky redémarré sur MinIO (nouveau checkpoint `lakehouse/_checkpoints`, lot 0 = 160 381 messages
  repris depuis le début du topic). Ancien journal : `logs/opensky_streaming_local.log`.
- Interface MLflow : `mlflow ui --backend-store-uri sqlite:///$PWD/mlflow/mlflow.db --port 5001` (5000 pris par AirPlay).

## Étape 11 — Orchestration Airflow ✅
- Variable Airflow **`mode_execution=local`** (le mode `bureau` passe par SSH sur le PC Windows du collègue, indisponible ici).
- `.env` : `MLFLOW_DIR_HOTE="/Users/ilyass/Desktop/Projet Big Data/mlflow"` puis image Airflow reconstruite
  (lien vers `/opt/skypulse/mlflow` pour que `predict_upcoming` retrouve le modèle enregistré sur le Mac).
- 1ʳᵉ exécution : `silver_to_gold_kpi` en **OutOfMemoryError** (Spark limité à 1500m dans le conteneur, KPI sur 24 mois).
  Corrigé : `docker-compose.yml` lit `AIRFLOW_SPARK_DRIVER_MEMORY` (défaut 1500m inchangé), `.env` = `4g`, puis `3g` le 23/12 (4g provoquait un OOM du conteneur).
- 2ᵉ exécution (manuelle, mois 2024-12) : **10/10 tâches en succès**, ~8 min.
- `pipeline_vols_daily` est **activé** : il tourne chaque jour à 03:00 UTC tant que Docker est lancé.
  `retrain_weekly` et `maintenance_rgpd` restent en pause (`retrain_weekly` exige le GPU du PC bureau).

## Reste à faire (facultatif, pour le rapport)
- Relancer `train_model_baseline.py` (LogReg, RF) et `train_model_gbt.py` sur nos données ; XGBoost sans `--meteo`
  pour mesurer l'apport de la météo.

## Étape 12 — Portail web SkyPulse ✅
- Nouveau service Docker **`portail`** → **http://127.0.0.1:8085** (code dans `portail/` : FastAPI + HTML/CSS/JS sans framework).
- Pages : vue d'ensemble · retards (filtres) · vols à risque · modèle (MLflow + dérive) · temps réel (Prometheus) · plateforme.
- Lecture seule : Postgres `gold_lecture`, compte Airflow **`portail` (Viewer)** créé (`AIRFLOW_PORTAIL_PASSWORD` dans `.env`,
  aussi créé par `airflow/init.sh` pour une installation neuve), `./mlflow` monté en `:ro`.
- Vérifié dans Chrome (clair et sombre) : 6 pages, 9 routes API en 200, 10 services sur 10 en ligne, aucune erreur console.

## Étape 13 — Prototype ETA temps réel (OpenSky) ✅
- But : montrer la logique d'une prédiction en temps réel (précision non visée, ~4 h de flux seulement).
- `spark_jobs/eta_commun.py` : approche (en descente, < 6 000 m), destination devinée (aéroport le plus proche dans l'axe,
  écart de cap ≤ 30°, ≤ 300 km, 355 aéroports de `kpi_airport_monthly`), features, atterrissages observés (en vol → au sol ≤ 10 km).
- `spark_jobs/train_eta.py` : 3 484 atterrissages, 30 821 positions en approche ; découpage temporel 70/30.
  Test : **XGBoost MAE 1,62 min (85 % à ±3 min) contre 5,00 min (49 %) pour distance ÷ vitesse** ;
  destination juste pour 70 % des positions, 99 % des vols au dernier relevé. MLflow : expérience `skypulse_eta`.
- `spark_jobs/predict_eta_live.py` : toutes les 60 s, dernier relevé → Postgres `eta_live` + Delta `gold/eta_predictions`
  (≈ 300 avions en approche vers ≈ 115 aéroports par relevé, 6 s de calcul). Journal : `logs/eta_live.log`.
- Portail : page **Arrivées (ETA)** (prochains atterrissages, charge par aéroport, modèle comparé à distance ÷ vitesse).
- À refaire après une semaine de collecte continue : `python spark_jobs/train_eta.py` (aucun code à changer).

## Étape 14 — Fiabilité, alertes, maintenance, précision réelle ✅
- `scripts/temps_reel.sh demarrer|arreter|etat|journaux` : producteur, streaming, ETA et MLflow relancés 30 s après
  tout arrêt (testé), `caffeinate` contre la veille. Démarrage à l'ouverture de session : `scripts/temps_reel.sh installer`.
- Alertes : 7 règles Prometheus (flux, streaming, producteur, crédits, ETA arrêté, ETA moins bon que distance ÷ vitesse)
  + bandeau d'alertes sur toutes les pages du portail (Prometheus, échecs Airflow, dérive, services hors ligne).
- `scripts/maintenance_lakehouse.py` + DAG `maintenance_lakehouse` (02:30 UTC) : OPTIMIZE + VACUUM ;
  premier passage Silver 1 056 -> 457 fichiers, Bronze 396 -> 172.
- `spark_jobs/evaluer_eta.py` (toutes les 10 min) : prédictions comparées aux atterrissages observés ->
  `gold/eta_evaluation` + Postgres `eta_evaluation_heure` ; premier bilan réel : 1,0 min d'erreur contre 2,8 min.

## Étape 15 — Suivi des avions sur carte ✅
- `predict_eta_live.py` tient à jour Postgres `trajectoires` (positions des avions de compagnies sur 3 h, ~280 000 lignes,
  0,3 s par relevé ; remplissage complet au démarrage).
- Portail : page **Suivi des avions** (carte Leaflet + fond OpenStreetMap, ~2 800 avions en direct, couleur selon
  en vol / en approche / au sol ; recherche par indicatif ou compagnie ; trajectoire, profil d'altitude et ETA du vol choisi).
  Routes `/api/suivi` et `/api/suivi/{icao24}`. La carte demande une connexion internet (Leaflet et tuiles).

## Incident du 23/12 — mise en veille du Mac
- Couvercle fermé sur batterie : Mac en veille pendant la nuit. Le producteur OpenSky a survécu (il a seulement
  manqué des tours), mais le streaming Spark s'est arrêté à 09:50 sur une erreur S3 **403 Forbidden** lors de la
  lecture du checkpoint (sans doute un décalage d'horloge entre le Mac et MinIO au réveil).
- Relancé le 23/12 à 15:53 : reprise au lot 75 grâce au checkpoint (167 842 messages Kafka rattrapés, rien de perdu).
- Pour éviter : brancher le Mac et lancer `caffeinate -dis` dans un terminal pendant la collecte.
- **Le DAG `pipeline_vols_daily` de 03:00 a aussi échoué** (vu grâce au portail) : tâches ralenties par la veille
  (features en 72 min au lieu de 20 s, « Failed to report terminal task state to supervisor »), puis `silver_to_gold_kpi`
  en erreur py4j (JVM tuée) ; `docker inspect` du scheduler : `OOMKilled=true`. 4g de Spark dans le conteneur est trop
  pour la VM Docker (7,7 Go) quand toute la stack tourne → corrigé : `AIRFLOW_SPARK_DRIVER_MEMORY=3g`.
  Test le 23/12 à 16:33 UTC (exécution manuelle) : **10/10 tâches en succès en 2 min 24**, KPI en 37 s, `OOMKilled=false`.

## Notes pour reprendre
- Toujours lancer les scripts **depuis la racine du projet** (`ingest_bts.py` utilise des chemins relatifs `./data/...`).
- Dans un nouveau terminal : `source venv/bin/activate` (JAVA_HOME est chargé par `~/.zshrc`).
