# Sécurité — SkyPulse

**Étape V** · Mesures de sécurité de la plateforme. Chaque mesure est marquée **en place** (implémentée et vérifiée), **partielle** ou **prévue** (configuration décrite, non activée dans le cadre local du projet), avec la raison.

## Synthèse

| # | Mesure (cahier des charges) | État |
|---|---|---|
| 1 | Secrets dans `.env` non commité | **en place** |
| 2 | Authentification Kafka SASL | **prévue** (compensée : Kafka n'est joignable que depuis le PC) |
| 3 | RBAC Superset, 3 rôles | **en place**, testé |
| 4 | Chiffrement en transit (TLS) | **partielle** : tout ce qui sort du PC est chiffré ; le trafic local reste en clair |
| 5 | Chiffrement au repos | **prévue** (chiffrement MinIO SSE) |
| 6 | Protection de la branche `main` sur GitHub | **en place côté méthode** (PR obligatoire) ; règle GitHub à vérifier, voir §6 |

## 1. Secrets — en place

- Tous les mots de passe, clés et jetons sont dans **`.env`**, exclu de Git par `.gitignore` (vérifié avec `git check-ignore`). Le dépôt contient seulement **`.env.example`**, avec les noms des variables et des valeurs vides.
- Les secrets ont été **générés aléatoirement** (générateur cryptographique) : mots de passe Airflow, Superset, Grafana, Postgres, clé Fernet d'Airflow, secret JWT, clé secrète Superset, sel des pseudonymes.
- `docker-compose.yml` lit les secrets avec la syntaxe `${VARIABLE:?a definir dans .env}` : un service refuse de démarrer si son secret manque, au lieu de partir avec un mot de passe par défaut.
- Identifiants OpenSky : client OAuth2 (*client credentials*), jamais écrits dans le code ni affichés dans les journaux. Après une fuite accidentelle pendant le projet, le secret a été **révoqué et régénéré** sur le site d'OpenSky.
- Clé SSH du PC de calcul : fichier `airflow/secrets/bureau_ed25519`, exclu de Git et monté en lecture seule dans Airflow. La connexion Airflow `bureau_ssh` est **chiffrée en base par la clé Fernet**.
- L'export du dashboard (`superset/dashboards/vols_dashboard.json`) a été vérifié : le mot de passe de la base y est masqué (`XXXXXXXXXX`).

## 2. Kafka — authentification SASL prévue

**État actuel** : Kafka n'a pas d'authentification. Le risque est maîtrisé ainsi :

- le port externe est lié à **`127.0.0.1:9094`** : seul le PC lui-même peut s'y connecter, pas le réseau local ni Internet ;
- le port interne `9092` n'existe que dans le réseau Docker du projet ;
- la création automatique de topics est désactivée (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`).

**Mise en place prévue** (pour un déploiement multi-machines) : listener `SASL_SSL` avec le mécanisme `SCRAM-SHA-512`.

```yaml
# docker-compose.yml, service kafka
KAFKA_LISTENERS: SASL_SSL://:9094,PLAINTEXT://:9092,CONTROLLER://:9093
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: SASL_SSL:SASL_SSL,PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
KAFKA_SASL_ENABLED_MECHANISMS: SCRAM-SHA-512
# + keystore/truststore TLS et utilisateurs créés par kafka-configs.sh --alter --add-config 'SCRAM-SHA-512=[password=...]'
```

Côté clients : `security.protocol=SASL_SSL`, `sasl.mechanism=SCRAM-SHA-512`, identifiants lus dans `.env` (producer `confluent-kafka`, options `kafka.sasl.jaas.config` pour Spark). Un utilisateur par rôle : `producer-opensky` (écriture seule sur `opensky-states`), `spark-streaming` (lecture seule), avec des ACL Kafka.

**Pourquoi pas maintenant** : tous les composants tournent sur un seul PC. SASL+TLS demandent des certificats et une configuration dans 5 clients (producer, Spark, Kafka UI, kafka-exporter, kafka-init), sans gain de sécurité tant que le port n'est pas exposé.

## 3. Contrôle d'accès — en place

### Superset : 3 rôles (`superset/roles.py`)

| Rôle | Peut | Ne peut pas | Compte de démonstration |
|---|---|---|---|
| **Admin** | tout : utilisateurs, bases, dashboards | — | `admin` |
| **SkyPulse Analyste** | voir les dashboards, créer ses graphiques, interroger « SkyPulse Gold » dans SQL Lab | gérer les utilisateurs et les bases | `analyste` |
| **SkyPulse Lecteur** | voir et filtrer les dashboards | créer ou modifier quoi que ce soit, SQL Lab | `lecteur` |

Le script vérifie les droits de chaque compte via l'API :

| Compte | Voir le dashboard | Données d'un graphique | SQL Lab | Créer un graphique |
|---|---|---|---|---|
| admin | oui | oui | oui | oui |
| analyste | oui | oui | oui | oui |
| lecteur | oui | oui | **non** | **non** |

### Base de données : moindre privilège

- Superset se connecte à la base `gold` avec **`gold_lecture`**, en **lecture seule** (testé : `DELETE` refusé par Postgres). Même un administrateur Superset ne peut donc pas modifier les données depuis SQL Lab.
- Seul le job d'export utilise **`gold_ecriture`**, propriétaire des tables.
- Les droits publics de la base `gold` sont révoqués (`REVOKE ALL ... FROM PUBLIC`).

### Autres outils

| Outil | Authentification |
|---|---|
| Airflow | comptes FAB (`admin`), API protégée par jetons JWT signés avec `AIRFLOW_JWT_SECRET` |
| Grafana | compte `admin`, inscription désactivée (`GF_USERS_ALLOW_SIGN_UP=false`), statistiques d'usage désactivées |
| MinIO | utilisateur racine et mot de passe dans `.env` |
| PC de calcul | compte Windows **non administrateur** `skypulse`, connexion SSH **par clé uniquement**, clé d'hôte vérifiée (`no_host_key_check=false`) |

### Sessions Superset

Cookie de session inaccessible au JavaScript (`HttpOnly`), `SameSite=Lax`, expiration après 8 h (`superset/superset_config.py`).

## 4. Chiffrement en transit — partiel

| Flux | Chiffrement |
|---|---|
| API OpenSky, téléchargements BTS, API Open-Meteo | **HTTPS (TLS)** |
| PC local ↔ PC de calcul (Airflow → SSH, SFTP) | **double chiffrement** : réseau privé Tailscale (WireGuard) + SSH |
| GitHub | HTTPS |
| Interfaces web (Airflow 8088, Superset 8089, Grafana 3000, MinIO 9001, Prometheus 9090) | HTTP en clair, **mais uniquement sur `127.0.0.1`** : le trafic ne quitte pas le PC |
| Conteneurs entre eux (Postgres, Kafka, MinIO) | en clair, dans le réseau Docker privé du projet |

**Prévu pour un déploiement réel** : un reverse proxy (Traefik ou Nginx) avec certificats TLS devant les interfaces web, TLS sur Kafka (voir §2), `sslmode=require` pour Postgres, et MinIO en HTTPS (`MINIO_ENDPOINT=https://...` : le code active déjà `fs.s3a.connection.ssl.enabled` dans ce cas, voir `spark_jobs/common.py`).

## 5. Chiffrement au repos — prévu

- **MinIO** : chiffrement côté serveur (SSE-S3) avec une clé gérée par MinIO KES, activé par `mc encrypt set sse-s3 local/lakehouse`. Non activé : il demande un serveur de clés (KES) en plus, alors que la mémoire de Docker est déjà limitée.
- **Postgres, volumes Docker, dossier `data/`** : chiffrement du disque du poste (BitLocker sous Windows). Recommandé sur les deux PC.
- **Données sensibles déjà limitées** : les identifiants d'avions privés sont pseudonymisés dès Silver (voir [rgpd.md](rgpd.md)).

## 6. GitHub — dépôt et branche `main`

**En place (méthode de travail)** : aucun push direct sur `main`. Chaque étape passe par une branche `feat/...` et une Pull Request relue avant fusion (PR #1 à #11). Jamais de `git push --force` sur `main`. Les branches de travail n'ont pas de suivi vers `main` (`git branch --unset-upstream`), pour qu'un `git push` ne puisse pas viser `main` par erreur. `.gitignore` exclut `.env`, les données, les modèles, les ZIP et les clés.

**Règle GitHub à vérifier** (Settings → Branches → *Branch protection rules* → `main`) :

- *Require a pull request before merging* ;
- *Do not allow force pushes* et *Do not allow deletions* ;
- facultatif : *Require approvals* (1 relecture).

Vérification en ligne de commande, une fois connecté avec `gh auth login` :

```bash
gh api repos/Anas-7bx/skypulse/branches/main/protection
```

## 7. Images Docker et dépendances

- Versions **figées** pour toutes les images du projet (`apache/kafka:3.9.0`, `postgres:16`, `apache/superset:6.1.0`, `grafana/grafana:13.3.3`, `prom/prometheus:v3.17.0`…), sauf `kafbat/kafka-ui:latest` (outil de développement, arrêtable).
- Dépendances Python figées dans `requirements.txt` (`==`).
- Les conteneurs Airflow tournent avec un utilisateur non root (`50000`), Superset avec `superset` (uid 1000).
