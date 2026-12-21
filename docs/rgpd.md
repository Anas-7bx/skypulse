# Protection des données personnelles (RGPD) — SkyPulse

**Étape V** · Document de conformité du projet académique SkyPulse (EMSI, Processus décisionnel BigData).

Chaque mesure de ce document est marquée **en place** (implémentée et testée) ou **prévue** (décrite, non nécessaire dans le cadre académique local).

## 1. Inventaire des données personnelles

Le projet traite des **données de vols**, pas des données de passagers. Aucune donnée ne concerne un passager ou un membre d'équipage. Une donnée devient personnelle quand elle permet de remonter à une personne physique :

| Donnée | Table(s) | Personnelle ? | Raisonnement |
|---|---|---|---|
| `Tail_Number` (immatriculation) | `bronze/bts`, `silver/bts_flights`, `gold/features_ml*`, `gold/predictions_live` | **Non, en pratique** | Le BTS ne couvre que les 15 grandes compagnies américaines : les avions appartiennent à des sociétés, et leur immatriculation figure dans le registre public de la FAA |
| `icao24` (adresse du transpondeur) | `bronze/opensky`, `silver/opensky_states` | **Oui, pour les avions privés** | OpenSky suit tous les avions, y compris l'aviation privée et d'affaires ; l'adresse `icao24` d'un avion privé se relie, via le registre FAA, à son propriétaire, souvent une personne physique |
| `callsign` (indicatif radio) | idem | **Oui, pour les avions privés** | Un avion privé utilise son immatriculation comme indicatif (ex. `N23675`) |
| Positions (`latitude`, `longitude`, altitude, heure) | idem | **Oui, combinées aux deux précédentes** | Elles révèlent les déplacements du propriétaire |
| Comptes des outils (Airflow, Superset, Grafana) | bases internes | Oui (identifiants) | Comptes de démonstration seulement, aucune donnée réelle d'utilisateur |

Les vols de compagnies (indicatif `AAL123`, `DAL456`…) sont des informations publiques et commerciales : elles ne sont pas personnelles.

## 2. Base légale

| | |
|---|---|
| Responsable du traitement | Équipe projet SkyPulse (EMSI) |
| Finalité | Projet académique : analyse des retards de vols, prédiction, supervision d'un flux temps réel |
| Base légale | **Intérêt légitime** à des fins pédagogiques et de recherche (article 6.1.f du RGPD) |
| Sources | Données publiques : BTS (domaine public, gouvernement américain), OpenSky Network (licence d'usage non commercial pour la recherche et l'enseignement), Open-Meteo (CC BY 4.0) |
| Minimisation | Seules les colonnes utiles sont gardées en Silver ; aucune donnée de passager n'est collectée ; les prédictions et les KPI ne contiennent aucune donnée OpenSky |
| Destinataires | L'équipe projet et le jury ; aucune diffusion à des tiers, aucune donnée revendue |

## 3. Durées de conservation — **en place**

| Données | Durée | Mise en œuvre |
|---|---|---|
| Topic Kafka `opensky-states` | **7 jours** | `KAFKA_LOG_RETENTION_HOURS=168` dans `docker-compose.yml` : Kafka efface lui-même les messages |
| `bronze/opensky` (messages bruts, identifiants en clair) | **90 jours** | `scripts/rgpd.py purger` |
| `silver/opensky_states` (pseudonymisée) | **365 jours** | `scripts/rgpd.py purger` |
| Métriques Prometheus | **7 jours** | `--storage.tsdb.retention.time=7d` |
| Données BTS, agrégats Gold (KPI) | **Sans limite** | Pas de donnée personnelle (voir §1) |

La purge est automatique : le **DAG Airflow `maintenance_rgpd`** lance `rgpd.py purger --vacuum` chaque dimanche à 05:00. Le `VACUUM` efface physiquement les fichiers Delta retirés depuis plus de 7 jours : sans lui, une ligne supprimée resterait lisible par « time travel ».

## 4. Pseudonymisation dès Silver — **en place**

Dans `spark_jobs/bronze_to_silver_opensky.py`, pour tout avion **sans compagnie identifiée** (avion privé) :

- `icao24` et `callsign` sont remplacés par une empreinte **SHA-256 salée**, tronquée à 16 caractères et préfixée par `h:` (ex. `h:3fa29c0b7e41d2a8`) ;
- la colonne `pseudonymise` vaut `true`.

| Propriété | Pourquoi |
|---|---|
| Même avion → même pseudonyme | Les analyses (trajectoires, comptages) restent possibles |
| Sel secret (`OPENSKY_PSEUDO_SEL`, dans `.env`, jamais commité) | Sans sel, il suffirait de calculer l'empreinte des 16 millions d'adresses `icao24` possibles pour tout retrouver |
| Fait dès l'écriture en Silver | Silver, Gold et les dashboards ne voient jamais les identifiants des avions privés |
| Bronze reste brut | Rôle du Bronze (pouvoir tout recalculer) ; compensé par la durée courte (90 jours) |

Les lignes Silver écrites avant cette mesure ont été pseudonymisées une fois avec `python scripts/rgpd.py pseudonymiser` (3 789 lignes d'avions privés, le 21/12/2026).

C'est une **pseudonymisation** et non une anonymisation : avec le sel, l'équipe peut retrouver un avion (nécessaire pour répondre au droit d'accès). Les données restent donc personnelles au sens du RGPD, mais leur exposition est fortement réduite.

## 5. Droits des personnes concernées — **en place (procédure)**

Une personne (propriétaire d'un avion) peut exercer ses droits auprès de l'équipe projet. Elle fournit l'adresse `icao24` ou l'immatriculation de son avion, et une preuve qu'elle en est propriétaire (extrait du registre FAA). La réponse intervient sous **un mois** (article 12).

| Droit | Procédure |
|---|---|
| **Accès** (art. 15) | `python scripts/rgpd.py acces --icao24 a1b2c3` : liste les lignes Bronze (en clair) et Silver (en clair ou pseudonymisées) de cet avion ; l'extrait est envoyé à la personne |
| **Rectification** (art. 16) | Sans objet pour des positions mesurées : la donnée reflète ce qu'OpenSky a reçu ; une erreur se traite par effacement |
| **Effacement** (art. 17) | `python scripts/rgpd.py supprimer --icao24 a1b2c3 --vacuum` : supprime les lignes de Bronze et de Silver ; le topic Kafka s'efface seul sous 7 jours. L'avion peut aussi être exclu à la source en le signalant à OpenSky (programme de confidentialité de l'aviation privée) |
| **Opposition** (art. 21) | Même traitement que l'effacement, et ajout de l'adresse à une liste d'exclusion du producer (**prévu**) |
| **Limitation, portabilité** | Extrait de l'accès fourni en CSV |

Chaque demande est notée dans un registre (date, demandeur, action, date de réponse), tenu hors du dépôt Git.

## 6. Autres mesures

| Mesure | État |
|---|---|
| Accès aux données réservé à l'équipe : tous les services écoutent sur `127.0.0.1` uniquement | **en place** |
| Superset lit la base `gold` avec un compte en **lecture seule** (`gold_lecture`), qui ne contient aucune donnée OpenSky | **en place** |
| Rôles Superset (Admin, Analyste, Lecteur), voir [securite.md](securite.md) | **en place** |
| Aucune donnée dans Git : `data/`, `.env`, ZIP exclus par `.gitignore` | **en place** |
| Analyse d'impact (AIPD) | **non requise** : pas de traitement à grande échelle de données sensibles ni de surveillance systématique de personnes dans ce cadre académique ; à réaliser si le projet devenait un service réel |
| Registre des traitements | ce document en tient lieu pour le projet |
