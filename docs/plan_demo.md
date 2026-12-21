# Plan de démonstration — soutenance SkyPulse

**Étape Z** · Durée visée : **20 min de présentation + 10 min de questions**. La démo en direct dure ~6 min (slide 12).

## 1. Avant la soutenance (J-1)

- [ ] PC chargé, Docker Desktop lancé, **MLflow fermé** et applications inutiles fermées (le PC a 8 Go de RAM : Docker + Spark + navigateur la remplissent vite)
- [ ] `.env` présent et complet (ne jamais l'ouvrir à l'écran)
- [ ] PC bureau allumé et joignable (`Test-NetConnection 100.104.223.6 -Port 22`) ; sinon passer Airflow en mode `local` (plan B, §5)
- [ ] Vérifier qu'il reste des crédits OpenSky (au moins 200) : dashboard Grafana, panneau « Crédits »
- [ ] Lancer une fois le DAG `pipeline_vols_daily` et vérifier qu'il est vert
- [ ] Ouvrir les onglets du navigateur dans l'ordre de la démo (§3) et se connecter à chaque interface
- [ ] Vidéo de secours enregistrée (OBS Studio) et copiée sur clé USB, avec le PDF des slides
- [ ] Lien GitHub du dépôt prêt (https://github.com/Anas-7bx/skypulse)

## 2. Le jour J, 30 min avant

```powershell
docker compose up -d minio kafka superset-db superset prometheus grafana kafka-exporter
docker compose up -d airflow-apiserver airflow-scheduler airflow-dag-processor
docker ps --format "{{.Names}} {{.Status}}"      # tout doit être « Up » / « healthy »
```

Si une interface ne répond pas après un redémarrage de Docker (port bloqué) : `docker compose up -d --force-recreate <service>`.

Démarrer le flux temps réel **10 min avant** (pour que les courbes Grafana soient remplies) :

```powershell
# terminal 1
python scripts/ingest_opensky.py --intervalle 30
# terminal 2
python spark_jobs/bronze_to_silver_opensky.py
```

`--intervalle 30` : un appel toutes les 30 s (4 crédits chacun, ~480 crédits par heure), plus vivant que les 90 s par défaut.

## 3. Déroulé de la démo en direct (~6 min)

| # | Écran | Ce qu'on montre | Phrase clé |
|---|---|---|---|
| 1 | Terminal 1 (producer) | Les tours OpenSky : ~3 500 avions par appel, crédits restants | « Toutes les 30 s, on récupère la position de tous les avions au-dessus des États-Unis et on l'envoie dans Kafka. » |
| 2 | Kafka UI (http://localhost:8080) → topic `opensky-states` | 3 partitions, les messages arrivent | « Kafka découple la source du traitement : si Spark s'arrête, rien n'est perdu pendant 7 jours. » |
| 3 | Terminal 2 (Spark Streaming) | « Lot N : 3 400 messages » toutes les 30 s | « Spark écrit chaque lot en Bronze et Silver, exactement une fois, grâce au checkpoint et aux écritures idempotentes de Delta. » |
| 4 | Grafana « Pipeline Temps Réel » (http://localhost:3000) | Jauge des avions, débit Kafka, lag proche de 0, latence | « Le lag reste proche de zéro : Spark suit le rythme. La latence Kafka → Silver est de quelques dizaines de secondes. » |
| 5 | Airflow (http://localhost:8088) → `pipeline_vols_daily` → vue *Graph* | Les 10 tâches vertes du dernier run, puis *Trigger* | « Chaque nuit, Airflow refait la chaîne batch : ingestion, Silver, contrôles qualité, features, KPI, prédictions, export. » |
| 6 | Superset « Suivi des retards vols » (http://localhost:8089) | Filtre Compagnie = JetBlue, Mois = 7 ; heatmap ; tableau des prédictions | « Le soir et l'été concentrent les retards. Le modèle prédit chaque vol avec sa probabilité, et on vérifie avec la colonne Réel. » |
| 7 | (si le temps le permet) Superset connecté en `lecteur` | SQL Lab absent, pas de bouton d'édition | « Trois rôles : admin, analyste, lecteur. » |

## 4. Questions attendues du jury

**Pourquoi une architecture Lambda ?**
Les deux besoins sont différents. La prédiction et les KPI demandent un recalcul exact sur 13,9 millions de vols (couche batch, Spark + Delta). La supervision du trafic demande des données de quelques secondes (couche temps réel, Kafka + Spark Streaming). Kappa (tout en streaming) serait possible, mais l'historique BTS n'arrive qu'en fichiers mensuels : le batch est naturel.

**Pourquoi XGBoost plutôt que GBT ?**
Les deux ont été entraînés et comparés sur la même validation. XGBoost est meilleur (AUC 0,825 contre 0,817 ; F1 0,581 contre 0,567), s'entraîne beaucoup plus vite (sur GPU) ce qui permet de tester plus de réglages, et gère nativement les variables catégorielles. Le GBT est gardé comme référence MLlib (`train_model_gbt.py`).

**Comment traitez-vous les vols en code-share ?**
Le BTS déclare chaque vol par la compagnie qui l'**opère** (`Reporting_Airline`), pas par celle qui le vend : un vol Delta opéré par Endeavor Air (9E) apparaît une seule fois, sous 9E. Il n'y a donc pas de doublon de code-share. Côté OpenSky, l'indicatif radio est aussi celui de l'opérateur (`EDV5123`), ce qui rend les deux sources cohérentes.

**Quelle est la latence de votre stream ?**
Bout en bout : OpenSky met à jour ses positions toutes les 5-10 s ; notre producer interroge l'API toutes les 30 à 90 s (limite de quota) ; Kafka ajoute quelques millisecondes ; Spark écrit un lot toutes les 30 s. La latence Kafka → Silver mesurée est affichée dans Grafana (panneau « Latence »), en général sous 60 s.

**Pourquoi les prédictions portent-elles sur décembre 2024 ?**
Les données BTS s'arrêtent fin 2024 (le BTS publie avec 2-3 mois de retard, et le cahier des charges demande 2023-2024). Le « temps réel » des prédictions est simulé (paramètre `maintenant` du DAG), ce qui permet de comparer chaque prédiction au retard réel. Prédire les vols d'aujourd'hui demanderait une API d'horaires en direct (payante) : c'est dans les perspectives.

**Comment évitez-vous la fuite de données dans le modèle ?**
Chaque feature n'utilise que ce qui est connu une heure avant le départ (taux sur les 30 jours précédents, jour même exclu ; retards déjà observés). Le découpage train/validation/test suit le temps, jamais un tirage aléatoire.

**Que se passe-t-il si un job plante ?**
Airflow réessaie une fois puis marque la tâche en échec et journalise une alerte ; le streaming reprend au dernier lot grâce au checkpoint ; Grafana alerte si aucun message n'arrive pendant 5 min.

**Et la qualité des données ?**
Great Expectations valide Silver (12 règles) à chaque exécution du DAG ; les KPI sont recomptés contre Silver ; la dérive des features est mesurée (PSI) à chaque prédiction.

**Et le RGPD ?**
Seuls les avions privés d'OpenSky sont des données personnelles : identifiants pseudonymisés dès Silver, Bronze gardé 90 jours, purge automatique chaque semaine, procédure d'accès et d'effacement (`scripts/rgpd.py`).

## 5. Plans B

| Panne | Plan B |
|---|---|
| PC bureau injoignable | Airflow → *Admin* → *Variables* → `mode_execution` = `local`. Le DAG tourne entièrement sur le PC (plus lent : ~25 min). Montrer le dernier run vert déjà fait. |
| Quota OpenSky épuisé ou API en panne | Montrer Grafana sur la période déjà enregistrée (Prometheus garde 7 jours) et les messages du topic dans Kafka UI (gardés 7 jours) ; l'alerte « aucun message depuis 5 min » devient elle-même une démonstration. |
| Docker bloqué (mémoire) | Fermer le navigateur sauf un onglet, `docker compose stop kafka-ui airflow-dag-processor`, ou redémarrer Docker Desktop (2 min). |
| Interface qui ne répond pas | `docker compose up -d --force-recreate <service>` |
| Tout est perdu | Vidéo de secours, puis slides 5-11 (captures de chaque étape). |

## 6. Répétition

| Répétition | Date | Durée | Problèmes notés |
|---|---|---|---|
| 1 | | | |
| 2 | | | |
