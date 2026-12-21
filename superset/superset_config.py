"""
Configuration Superset de SkyPulse (montée dans le conteneur, chargée via SUPERSET_CONFIG_PATH).
Tous les secrets viennent des variables d'environnement (fichier .env, jamais commité).
"""
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Base de métadonnées de Superset (graphiques, dashboards, utilisateurs)
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{os.environ['SUPERSET_DB_PASSWORD']}@superset-db:5432/superset"
)

# Interface en français
BABEL_DEFAULT_LOCALE = "fr"
LANGUAGES = {"fr": {"flag": "fr", "name": "Français"}, "en": {"flag": "us", "name": "English"}}

# Cache en mémoire : les requêtes déjà faites s'affichent instantanément (objectif < 5 s)
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 3600}
DATA_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 3600}

# Filtres natifs du dashboard (année, mois, compagnie) et export/import des dashboards
FEATURE_FLAGS = {"DASHBOARD_NATIVE_FILTERS": True, "DASHBOARD_RBAC": False}

# Pas d'envoi de statistiques d'utilisation
ENABLE_TELEMETRY = False

# API de gestion des rôles et utilisateurs : utilisée par superset/roles.py (RBAC, étape V)
FAB_ADD_SECURITY_API = True

# Sessions : cookie inaccessible au JavaScript, expiration après 8 h
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = "Lax"
PERMANENT_SESSION_LIFETIME = 8 * 3600
