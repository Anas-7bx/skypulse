"""
Portail SkyPulse : interface web unifiée de la plateforme.

Pages (application monopage, voir static/) :
  vue d'ensemble, retards (KPI Gold), vols à risque (predictions_live), modèle (MLflow + dérive),
  temps réel (flux OpenSky via Prometheus), plateforme (état des services, DAG Airflow, liens).

Sources, toutes en lecture seule :
  - Postgres Gold (compte gold_lecture) : tables KPI, prédictions, dérive ;
  - Prometheus : métriques du producteur OpenSky, du streaming Spark et de Kafka ;
  - API Airflow (compte « portail », rôle Viewer) : DAG et exécutions ;
  - base MLflow (fichier SQLite monté en lecture seule) : versions du modèle, métriques, importance des features ;
  - points de santé HTTP de chaque service.

Lancement : service « portail » de docker-compose.yml -> http://127.0.0.1:8085
"""
import asyncio
import base64
import csv
import hashlib
import hmac
import json
import math
import os
import secrets
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx
import psycopg
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

STATIC = Path(__file__).parent / "static"

GOLD_DSN = (f"host={os.getenv('GOLD_HOST', 'superset-db')} port={os.getenv('GOLD_PORT', '5432')} "
            f"dbname=gold user={os.getenv('GOLD_LECTURE_USER', 'gold_lecture')} "
            f"password={os.getenv('GOLD_LECTURE_PASSWORD', '')} connect_timeout=5")
PROMETHEUS = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")
AIRFLOW = os.getenv("AIRFLOW_URL", "http://airflow-apiserver:8080")
AIRFLOW_USER = os.getenv("AIRFLOW_PORTAIL_USER", "portail")
AIRFLOW_PASSWORD = os.getenv("AIRFLOW_PORTAIL_PASSWORD", "")
MLFLOW_DB = Path(os.getenv("MLFLOW_DB", "/mlflow/mlflow.db"))
MLFLOW_ARTIFACTS = Path(os.getenv("MLFLOW_ARTIFACTS", "/mlflow/artifacts"))
MODELE = os.getenv("MODELE_NOM", "vols_delay_predictor")
ALIAS = os.getenv("MODELE_ALIAS", "staging")

# Liens ouverts par le navigateur de l'utilisateur (donc adresses vues depuis le PC, pas depuis Docker)
LIENS = {
    "superset": os.getenv("LIEN_SUPERSET", "http://127.0.0.1:8089/superset/dashboard/suivi-retards-vols/"),
    "airflow": os.getenv("LIEN_AIRFLOW", "http://127.0.0.1:8088"),
    "grafana": os.getenv("LIEN_GRAFANA", "http://127.0.0.1:3000"),
    "minio": os.getenv("LIEN_MINIO", "http://127.0.0.1:9001/browser/lakehouse"),
    "mlflow": os.getenv("LIEN_MLFLOW", "http://127.0.0.1:5001"),
    "prometheus": os.getenv("LIEN_PROMETHEUS", "http://127.0.0.1:9090/targets"),
    "spark": os.getenv("LIEN_SPARK", "http://127.0.0.1:4040"),
}

# Services surveillés : (clé, nom affiché, rôle, URL de santé vue depuis le conteneur, lien)
SERVICES = [
    ("minio", "MinIO", "Lakehouse S3 (Bronze, Silver, Gold)", os.getenv("SANTE_MINIO", "http://minio:9000/minio/health/live"), "minio"),
    ("airflow", "Airflow", "Orchestration des pipelines", f"{AIRFLOW}/api/v2/monitor/health", "airflow"),
    ("superset", "Superset", "Dashboard métier", os.getenv("SANTE_SUPERSET", "http://superset:8088/health"), "superset"),
    ("grafana", "Grafana", "Supervision temps réel", os.getenv("SANTE_GRAFANA", "http://grafana:3000/api/health"), "grafana"),
    ("prometheus", "Prometheus", "Collecte des métriques", f"{PROMETHEUS}/-/healthy", "prometheus"),
    ("mlflow", "MLflow", "Suivi des modèles", os.getenv("SANTE_MLFLOW", "http://host.docker.internal:5001/health"), "mlflow"),
]
# Services vus à travers Prometheus (job -> nom, rôle, lien)
CIBLES = {
    "kafka": ("Kafka", "Bus de messages (topic opensky-states)", None),
    "opensky_producer": ("Producteur OpenSky", "API OpenSky -> Kafka, toutes les 90 s", None),
    "spark_streaming": ("Streaming Spark", "Kafka -> Delta Bronze / Silver, toutes les 30 s", "spark"),
    "eta_live": ("Prédiction ETA", "Dernier relevé -> ETA des avions en approche, toutes les 60 s", None),
}

app = FastAPI(title="Portail SkyPulse", docs_url=None, redoc_url=None, openapi_url=None)
_cache: dict[str, tuple[float, object]] = {}

# Authentification : deux comptes (admin, analyste), sans cookie. POST /api/connexion renvoie un jeton signé (HMAC-SHA256,
# durée limitée) que la page garde en mémoire d'onglet (sessionStorage) et renvoie dans l'en-tête Authorization à chaque appel.
# « admin » voit tout ; « analyste » n'a ni la page Modèle ni la page Plateforme, et le serveur refuse aussi leurs API.
# Les mots de passe viennent de .env (PORTAIL_ADMIN_PASSWORD, PORTAIL_ANALYSTE_PASSWORD).
COMPTES = {
    "admin": ("admin", os.getenv("PORTAIL_ADMIN_PASSWORD", "")),
    "analyste": ("analyste", os.getenv("PORTAIL_ANALYSTE_PASSWORD", "")),
}
SECRET_JETON = (os.getenv("PORTAIL_SECRET") or secrets.token_hex(32)).encode()   # sans PORTAIL_SECRET : jetons invalidés au redémarrage
DUREE_JETON = int(os.getenv("PORTAIL_DUREE_SESSION_H", "8")) * 3600
API_RESERVEES = ("/api/modele", "/api/sante", "/api/airflow", "/api/alertes", "/api/liens")
_echecs: dict[str, list[float]] = {}   # adresse -> horodatages des échecs récents (limite les essais de mots de passe)
MAX_ECHECS, FENETRE_ECHECS = 5, 300


def _signer(donnees: str) -> str:
    return hmac.new(SECRET_JETON, donnees.encode(), hashlib.sha256).hexdigest()


def creer_jeton(login: str, profil: str) -> str:
    charge = base64.urlsafe_b64encode(json.dumps({"u": login, "p": profil, "exp": int(time.time()) + DUREE_JETON}).encode()).decode()
    return f"{charge}.{_signer(charge)}"


def lire_jeton(jeton: str) -> dict | None:
    try:
        charge, signature = jeton.rsplit(".", 1)
        if not hmac.compare_digest(signature, _signer(charge)):
            return None
        infos = json.loads(base64.urlsafe_b64decode(charge))
        return infos if infos["exp"] > time.time() and infos["p"] in COMPTES else None
    except (ValueError, KeyError, TypeError):
        return None


@app.middleware("http")
async def controle_acces(request: Request, call_next):
    """Toute l'API exige un jeton valide (sauf la connexion) ; l'analyste est refusé sur les API réservées."""
    chemin = request.url.path
    # L'espace voyageur est public : il n'expose que des statistiques BTS agrégées (aucune donnée temps réel, aucun outil)
    if chemin.startswith("/api/") and chemin != "/api/connexion" and not chemin.startswith("/api/voyageur/"):
        entete = request.headers.get("authorization", "")
        infos = lire_jeton(entete[7:]) if entete.startswith("Bearer ") else None
        if infos is None:
            return JSONResponse({"detail": "Authentification requise"}, status_code=401)
        if infos["p"] == "analyste" and chemin.startswith(API_RESERVEES):
            return JSONResponse({"detail": "Non disponible pour le profil analyste"}, status_code=403)
        request.state.utilisateur = infos
    return await call_next(request)


@app.middleware("http")
async def sans_cache_navigateur(request, call_next):
    """Le navigateur revalide toujours la page et les fichiers statiques : une mise à jour est visible tout de suite."""
    reponse = await call_next(request)
    if not request.url.path.startswith("/api/"):
        reponse.headers["Cache-Control"] = "no-cache"
    return reponse


def en_cache(cle: str, duree: float, calcul):
    """Petit cache mémoire : les tables Gold ne changent qu'une fois par jour."""
    trouve = _cache.get(cle)
    if trouve and time.monotonic() - trouve[0] < duree:
        return trouve[1]
    valeur = calcul()
    _cache[cle] = (time.monotonic(), valeur)
    return valeur


def gold(sql: str, params: dict | None = None) -> list[dict]:
    try:
        with psycopg.connect(GOLD_DSN, row_factory=dict_row) as conn:
            return conn.execute(sql, params or {}).fetchall()
    except psycopg.Error as e:
        raise HTTPException(503, f"Postgres Gold indisponible : {e.__class__.__name__}") from e


def filtre_periode(annee: int | None, mois: int | None, prefixe: str = "") -> str:
    p = prefixe
    conditions = []
    if annee:
        conditions.append(f'{p}"Year" = %(annee)s')
    if mois:
        conditions.append(f'{p}"Month" = %(mois)s')
    return " AND ".join(conditions) or "TRUE"


# ---------------------------------------------------------------- pages

@app.get("/", include_in_schema=False)
def accueil():
    return FileResponse(STATIC / "index.html")


class Identifiants(BaseModel):
    login: str = Field(max_length=64)
    mot_de_passe: str = Field(max_length=256)


@app.post("/api/connexion")
async def connexion(identifiants: Identifiants, request: Request):
    ip = request.client.host if request.client else "?"
    maintenant = time.time()
    recents = [t for t in _echecs.get(ip, []) if maintenant - t < FENETRE_ECHECS]
    if len(recents) >= MAX_ECHECS:
        raise HTTPException(429, "Trop de tentatives : réessayez dans quelques minutes.")
    compte = COMPTES.get(identifiants.login.strip().lower())
    attendu = compte[1] if compte else ""
    # comparaison à temps constant, y compris quand le compte n'existe pas ou n'a pas de mot de passe défini
    valide = secrets.compare_digest(identifiants.mot_de_passe.encode(), (attendu or secrets.token_hex(8)).encode()) and bool(attendu)
    if not (compte and valide):
        _echecs[ip] = recents + [maintenant]
        await asyncio.sleep(1)
        raise HTTPException(401, "Identifiant ou mot de passe incorrect.")
    _echecs.pop(ip, None)
    return {"jeton": creer_jeton(compte[0], compte[0]), "profil": compte[0], "expire_dans_s": DUREE_JETON}


@app.get("/api/moi")
def moi(request: Request):
    return {"login": request.state.utilisateur["u"], "profil": request.state.utilisateur["p"]}


@app.get("/healthz", include_in_schema=False)
def sante_portail():
    return {"ok": True}


@app.get("/api/liens")
def liens():
    return LIENS


@app.get("/api/synthese")
def synthese():
    def calcul():
        total = gold('''SELECT SUM(vols) AS vols, SUM(vols_operes) AS operes, SUM(vols_retard) AS retards,
                               SUM(annulations) AS annulations, MIN("FlightDate") AS debut, MAX("FlightDate") AS fin,
                               SUM(retard_moyen_min * vols_operes) / NULLIF(SUM(vols_operes), 0) AS retard_moyen
                        FROM kpi_daily''')[0]
        par_annee = gold('''SELECT "Year" AS annee, SUM(vols_retard)::float / NULLIF(SUM(vols_operes), 0) AS taux,
                                   SUM(vols) AS vols
                            FROM kpi_daily GROUP BY 1 ORDER BY 1''')
        serie = gold('''SELECT "FlightDate" AS jour, taux_retard_7j AS taux7, taux_retard AS taux, vols
                        FROM kpi_daily ORDER BY 1''')
        pire = gold('''SELECT "FlightDate" AS jour, taux_retard AS taux, vols FROM kpi_daily
                       ORDER BY taux_retard DESC LIMIT 1''')[0]
        compagnies = gold('''SELECT COUNT(DISTINCT "Reporting_Airline") AS n FROM kpi_carrier_monthly''')[0]["n"]
        aeroports = gold('''SELECT COUNT(DISTINCT "Origin") AS n FROM kpi_airport_monthly''')[0]["n"]
        return {
            "vols": total["vols"], "vols_operes": total["operes"], "vols_retard": total["retards"],
            "taux_retard": total["retards"] / total["operes"] if total["operes"] else None,
            "annulations": total["annulations"],
            "taux_annulation": total["annulations"] / total["vols"] if total["vols"] else None,
            "retard_moyen_min": total["retard_moyen"], "debut": total["debut"], "fin": total["fin"],
            "compagnies": compagnies, "aeroports": aeroports, "par_annee": par_annee,
            "pire_jour": pire,
            "serie": [{"x": r["jour"], "taux7": r["taux7"], "taux": r["taux"], "vols": r["vols"]} for r in serie],
        }
    return en_cache("synthese", 300, calcul)


@app.get("/api/compagnies")
def compagnies():
    return en_cache("compagnies", 3600, lambda: gold(
        '''SELECT "Reporting_Airline" AS code, MAX(carrier_name) AS nom, SUM(vols) AS vols
           FROM kpi_carrier_monthly GROUP BY 1 ORDER BY vols DESC'''))


@app.get("/api/retards")
def retards(annee: int | None = Query(None, ge=2023, le=2024), mois: int | None = Query(None, ge=1, le=12),
            compagnie: str | None = Query(None, pattern=r"^[A-Z0-9]{2}$")):
    def calcul():
        prm = {"annee": annee, "mois": mois, "compagnie": compagnie}
        periode = filtre_periode(annee, mois)
        cie = 'AND "Reporting_Airline" = %(compagnie)s' if compagnie else ""
        tendance = gold(f'''SELECT "Year" AS annee, "Month" AS mois,
                                   SUM(vols_retard)::float / NULLIF(SUM(vols_operes), 0) AS taux, SUM(vols) AS vols
                            FROM kpi_carrier_monthly WHERE TRUE {cie} GROUP BY 1, 2 ORDER BY 1, 2''', prm)
        par_compagnie = gold(f'''SELECT "Reporting_Airline" AS code, MAX(carrier_name) AS nom, SUM(vols) AS vols,
                                        SUM(vols_retard)::float / NULLIF(SUM(vols_operes), 0) AS taux,
                                        SUM(retard_moyen_min * vols_operes) / NULLIF(SUM(vols_operes), 0) AS retard_moyen,
                                        SUM(annulations)::float / NULLIF(SUM(vols), 0) AS taux_annulation
                                 FROM kpi_carrier_monthly WHERE {periode} GROUP BY 1 ORDER BY taux DESC''', prm)
        par_aeroport = gold(f'''SELECT "Origin" AS code, MAX(airport_name) AS nom, MAX(city) AS ville, SUM(vols) AS vols,
                                       SUM(vols_retard)::float / NULLIF(SUM(vols_operes), 0) AS taux,
                                       SUM(retard_moyen_min * vols_operes) / NULLIF(SUM(vols_operes), 0) AS retard_moyen
                                FROM kpi_airport_monthly WHERE {periode} GROUP BY 1
                                HAVING SUM(vols) >= %(seuil)s ORDER BY taux DESC LIMIT 15''',
                            prm | {"seuil": 2000 if mois else 20000})
        causes = gold(f'''SELECT cause_code AS code, MAX(cause) AS nom, SUM(minutes) AS minutes
                          FROM kpi_delay_causes WHERE {periode} {cie} GROUP BY 1 ORDER BY minutes DESC''', prm)
        total_min = sum(c["minutes"] or 0 for c in causes) or 1
        for c in causes:
            c["part"] = (c["minutes"] or 0) / total_min
        grille = gold(f'''SELECT "DayOfWeek" AS jour, heure_depart AS heure, SUM(vols) AS vols,
                                 SUM(vols_retard)::float / NULLIF(SUM(vols_operes), 0) AS taux
                          FROM kpi_weekday_hour WHERE {periode} {cie} GROUP BY 1, 2 ORDER BY 1, 2''', prm)
        routes = gold(f'''SELECT route, "Origin" AS origine, "Dest" AS destination, SUM(vols) AS vols,
                                 SUM(vols_retard)::float / NULLIF(SUM(vols_operes), 0) AS taux,
                                 SUM(retard_moyen_min * vols_operes) / NULLIF(SUM(vols_operes), 0) AS retard_moyen
                          FROM kpi_route_monthly WHERE {periode} GROUP BY 1, 2, 3
                          HAVING SUM(vols) >= %(seuil)s ORDER BY taux DESC LIMIT 12''',
                      prm | {"seuil": 150 if mois else 1500})
        return {"tendance": tendance, "compagnies": par_compagnie, "aeroports": par_aeroport,
                "causes": causes, "grille": grille, "routes": routes}
    return en_cache(f"retards:{annee}:{mois}:{compagnie}", 600, calcul)


# ---------------------------------------------------------------- espace voyageur (public, sans compte)
# Statistiques historiques BTS 2023-2024 (vols intérieurs américains), lues dans les tables Gold existantes.
# Par route : kpi_route_monthly. Heure, jour et compagnie : niveau national (les tables Gold ne croisent pas route x heure).
# Ce n'est pas une prédiction : le modèle dépend surtout du retard du vol précédent, inconnu au moment de réserver.
VOLS_MIN_ROUTE = 100   # en dessous (sur 2 ans), la route n'est pas proposée : trop peu de vols pour une moyenne fiable
TRANCHES_HORAIRES = [("Nuit", "0-5 h", 0, 5), ("Tôt le matin", "5-9 h", 5, 9), ("Matin", "9-12 h", 9, 12),
                     ("Début d'après-midi", "12-15 h", 12, 15), ("Fin d'après-midi", "15-18 h", 15, 18),
                     ("Soirée", "18-21 h", 18, 21), ("Fin de soirée", "21-24 h", 21, 24)]
NOMS_JOURS = ["Lundi", "Mardi", "Mercredi", "Jeudi", "Vendredi", "Samedi", "Dimanche"]


@app.get("/voyageur", include_in_schema=False)
def page_voyageur():
    return FileResponse(STATIC / "voyageur.html")


@app.get("/api/voyageur/aeroports")
def voyageur_aeroports():
    def calcul():
        aeroports = gold('''SELECT "Origin" AS code, MAX(airport_name) AS nom, MAX(city) AS ville
                            FROM kpi_airport_monthly GROUP BY 1 ORDER BY 3, 1''')
        routes = gold('''SELECT "Origin" AS o, "Dest" AS d FROM kpi_route_monthly GROUP BY 1, 2
                         HAVING SUM(vols) >= %(m)s ORDER BY 1, SUM(vols) DESC''', {"m": VOLS_MIN_ROUTE})
        destinations: dict[str, list[str]] = {}
        for r in routes:
            destinations.setdefault(r["o"], []).append(r["d"])
        return {"aeroports": [a | {"destinations": destinations.get(a["code"], [])} for a in aeroports],
                "vols_min_route": VOLS_MIN_ROUTE}
    return en_cache("voyageur:aeroports", 3600, calcul)


def _taux(lignes: list[dict]) -> dict:
    """Agrège des lignes (vols, operes, retards, minutes, annulations) en taux pondérés."""
    vols = sum(l["vols"] or 0 for l in lignes)
    operes = sum(l["operes"] or 0 for l in lignes)
    retards = sum(l["retards"] or 0 for l in lignes)
    minutes = sum(l["minutes"] or 0 for l in lignes)
    annulations = sum(l["annulations"] or 0 for l in lignes)
    return {"vols": vols, "taux": retards / operes if operes else None, "retard_moyen": minutes / operes if operes else None,
            "taux_annulation": annulations / vols if vols else None}


SOMMES = '''SUM(vols)::int AS vols, SUM(vols_operes)::int AS operes, SUM(vols_retard)::int AS retards,
            SUM(retard_moyen_min * vols_operes)::float AS minutes, SUM(annulations)::int AS annulations'''


@app.get("/api/voyageur/route")
def voyageur_route(origine: str = Query(..., pattern=r"^[A-Z]{3}$"), destination: str = Query(..., pattern=r"^[A-Z]{3}$"),
                   mois: int | None = Query(None, ge=1, le=12)):
    def calcul():
        prm = {"o": origine, "d": destination, "mois": mois}
        periode = '"Month" = %(mois)s' if mois else "TRUE"
        par_mois = gold(f'''SELECT "Month" AS mois, {SOMMES} FROM kpi_route_monthly
                            WHERE "Origin" = %(o)s AND "Dest" = %(d)s GROUP BY 1 ORDER BY 1''', prm)
        if not par_mois:
            raise HTTPException(404, "Aucun vol direct observé sur cette route en 2023-2024.")
        route = _taux(par_mois)
        route_mois = _taux([l for l in par_mois if l["mois"] == mois]) if mois else None
        national = _taux(gold(f"SELECT {SOMMES} FROM kpi_carrier_monthly WHERE {periode}", prm))
        depart = _taux(gold(f'SELECT {SOMMES} FROM kpi_airport_monthly WHERE "Origin" = %(o)s AND {periode}', prm))
        arrivee = _taux(gold(f'SELECT {SOMMES} FROM kpi_airport_monthly WHERE "Origin" = %(d)s AND {periode}', prm))
        heures = gold(f"SELECT heure_depart AS heure, {SOMMES} FROM kpi_weekday_hour WHERE {periode} GROUP BY 1", prm)
        jours = gold(f'SELECT "DayOfWeek" AS jour, {SOMMES} FROM kpi_weekday_hour WHERE {periode} GROUP BY 1 ORDER BY 1', prm)
        compagnies = gold(f'''SELECT "Reporting_Airline" AS code, MAX(carrier_name) AS nom, {SOMMES}
                              FROM kpi_carrier_monthly WHERE {periode} GROUP BY 1''', prm)
        noms = {a["code"]: a for a in voyageur_aeroports()["aeroports"]}
        return {
            "origine": noms.get(origine, {"code": origine}), "destination": noms.get(destination, {"code": destination}),
            "mois": mois, "route": route, "route_mois": route_mois, "national": national,
            "aeroport_depart": depart, "aeroport_arrivee": arrivee,
            "par_mois": [{"mois": l["mois"]} | _taux([l]) for l in par_mois],
            "tranches": [{"nom": n, "heures": h} | _taux([l for l in heures if debut <= l["heure"] < fin])
                         for n, h, debut, fin in TRANCHES_HORAIRES],
            "jours": [{"nom": NOMS_JOURS[l["jour"] - 1]} | _taux([l]) for l in jours],
            "compagnies": sorted(({"code": c["code"], "nom": c["nom"]} | _taux([c]) for c in compagnies if c["vols"]),
                                 key=lambda c: c["taux"] if c["taux"] is not None else 1),
        }
    return en_cache(f"voyageur:{origine}:{destination}:{mois}", 3600, calcul)


@app.get("/api/predictions")
def predictions():
    def calcul():
        lot = gold("SELECT MAX(prediction_time) AS t FROM predictions_live")[0]["t"]
        if lot is None:
            return {"lot": None, "vols": [], "resume": None}
        vols = gold('''SELECT p.flight_id, p."FlightDate" AS date, p."CRSDepTime" AS depart, p."Reporting_Airline" AS compagnie,
                              p."Flight_Number_Reporting_Airline" AS numero, p."Tail_Number" AS avion,
                              p."Origin" AS origine, p."Dest" AS destination, p.predicted_delay_proba AS proba,
                              p.predicted_label AS prediction, p."actual_DepDel15" AS reel, p.model_version AS version
                       FROM predictions_live p WHERE p.prediction_time = %(lot)s
                       ORDER BY p.predicted_delay_proba DESC''', {"lot": lot})
        n = len(vols)
        tp = sum(1 for v in vols if v["prediction"] == 1 and v["reel"] == 1)
        fp = sum(1 for v in vols if v["prediction"] == 1 and v["reel"] == 0)
        fn = sum(1 for v in vols if v["prediction"] == 0 and v["reel"] == 1)
        tn = sum(1 for v in vols if v["prediction"] == 0 and v["reel"] == 0)
        connus = tp + fp + fn + tn
        resume = {
            "vols": n, "retards_predits": tp + fp, "retards_reels": tp + fn,
            "exactitude": (tp + tn) / connus if connus else None,
            "precision": tp / (tp + fp) if tp + fp else None,
            "rappel": tp / (tp + fn) if tp + fn else None,
            "matrice": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
            "version": vols[0]["version"] if vols else None,
        }
        return {"lot": lot, "vols": vols, "resume": resume}
    return en_cache("predictions", 120, calcul)


def _mlflow() -> sqlite3.Connection:
    if not MLFLOW_DB.exists():
        raise HTTPException(503, "Base MLflow introuvable (volume ./mlflow non monté ?)")
    # immutable=1 : lecture seule sans fichier de verrou (le dossier est monté en lecture seule)
    conn = sqlite3.connect(f"file:{MLFLOW_DB}?mode=ro&immutable=1", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


@app.get("/api/modele")
def modele():
    def calcul():
        with _mlflow() as db:
            versions = [dict(r) for r in db.execute(
                '''SELECT v.version, v.run_id, v.creation_time, v.status, r.name AS run_nom,
                          (SELECT GROUP_CONCAT(a.alias) FROM registered_model_aliases a
                            WHERE a.name = v.name AND a.version = v.version) AS alias
                   FROM model_versions v LEFT JOIN runs r ON r.run_uuid = v.run_id
                   WHERE v.name = ? ORDER BY v.version DESC''', (MODELE,))]
            if not versions:
                return {"nom": MODELE, "versions": [], "courante": None}
            courante = next((v for v in versions if v["alias"] and ALIAS in v["alias"].split(",")), versions[0])
            for v in versions:
                v["metriques"] = {r["key"]: r["value"] for r in db.execute(
                    "SELECT key, value FROM latest_metrics WHERE run_uuid = ?", (v["run_id"],))}
                v["creation"] = datetime.fromtimestamp(v["creation_time"] / 1000, timezone.utc).isoformat()
            params = {r["key"]: r["value"] for r in db.execute(
                "SELECT key, value FROM params WHERE run_uuid = ?", (courante["run_id"],))}
        dossier = MLFLOW_ARTIFACTS / courante["run_id"] / "artifacts"
        importance = []
        if (dossier / "importance_features.csv").exists():
            with (dossier / "importance_features.csv").open() as f:
                importance = [{"feature": r["feature"], "valeur": float(r["valeur"])} for r in csv.DictReader(f)]
        essais = []
        if (dossier / "essais.json").exists():
            essais = json.loads((dossier / "essais.json").read_text())
        derive = gold('''SELECT feature, type, psi, alerte FROM drift_metrics
                         WHERE prediction_time = (SELECT MAX(prediction_time) FROM drift_metrics)
                         ORDER BY psi DESC''')
        return {"nom": MODELE, "alias": ALIAS, "courante": courante, "versions": versions,
                "parametres": params, "importance": importance[:15], "essais": essais, "derive": derive}
    return en_cache("modele", 120, calcul)


@app.get("/api/modele/derive/{feature}")
def derive_detail(feature: str):
    """
    Détail de la dérive d'une variable (bouton « Voir détail ») : répartition par tranche à l'entraînement
    et sur les 7 derniers jours, contribution de chaque tranche au PSI, historique du PSI par lot.
    Le détail par tranche vient de la colonne drift_metrics.detail (écrite par predict_upcoming_flights.py) ;
    pour un lot plus ancien, on ne montre que la répartition d'entraînement (reference.json dans MLflow).
    """
    def calcul():
        historique = gold('''SELECT prediction_time AS lot, psi, alerte FROM drift_metrics
                             WHERE feature = %(f)s ORDER BY prediction_time''', {"f": feature})
        if not historique:
            raise HTTPException(404, f"Variable inconnue dans le suivi de dérive : {feature}")
        try:
            ligne = gold('''SELECT feature, type, psi, alerte, prediction_time AS lot, detail FROM drift_metrics
                            WHERE feature = %(f)s AND prediction_time = (SELECT MAX(prediction_time) FROM drift_metrics)''',
                         {"f": feature})
        except HTTPException:   # colonne « detail » absente : table écrite avant cette version du job
            ligne = gold('''SELECT feature, type, psi, alerte, prediction_time AS lot, NULL AS detail FROM drift_metrics
                            WHERE feature = %(f)s AND prediction_time = (SELECT MAX(prediction_time) FROM drift_metrics)''',
                         {"f": feature})
        if not ligne:
            raise HTTPException(404, f"{feature} absente du dernier lot")
        r = ligne[0]
        detail = json.loads(r["detail"]) if r.get("detail") else None
        reference = None
        if detail is None:
            # Repli : répartition d'entraînement seule, lue dans les artefacts du modèle en production
            try:
                with _mlflow() as db:
                    run = db.execute('''SELECT v.run_id FROM model_versions v JOIN registered_model_aliases a
                                        ON a.name = v.name AND a.version = v.version
                                        WHERE v.name = ? AND a.alias = ?''', (MODELE, ALIAS)).fetchone()
                fichier = MLFLOW_ARTIFACTS / run["run_id"] / "artifacts" / "model_infos" / "reference.json"
                reference = json.loads(fichier.read_text()).get(feature)
            except (HTTPException, TypeError, OSError, ValueError):
                reference = None
        return {"feature": r["feature"], "type": r["type"], "psi": r["psi"], "alerte": r["alerte"], "lot": r["lot"],
                "seuil": 0.25, "detail": detail, "reference": reference, "historique": historique}
    return en_cache(f"derive:{feature}", 120, calcul)


@app.get("/api/arrivees")
def arrivees():
    """Prototype ETA : avions en approche (gold.eta_live, écrit par predict_eta_live.py) et modèle (MLflow skypulse_eta)."""
    try:
        avions = gold('''SELECT snapshot_time, icao24, callsign, compagnie, aeroport, dist_km, altitude_m, vitesse_kmh,
                                vitesse_verticale_ms, eta_min, eta_naif_min, heure_atterrissage_prevue
                         FROM eta_live ORDER BY eta_min''')
    except HTTPException:
        avions = []          # table pas encore créée (predict_eta_live.py jamais lancé) ou remplacée à l'instant
    releve = avions[0]["snapshot_time"] if avions else None
    par_aeroport: dict[str, dict] = {}
    for a in avions:
        p = par_aeroport.setdefault(a["aeroport"], {"aeroport": a["aeroport"], "dans_15": 0, "dans_30": 0, "total": 0})
        p["total"] += 1
        p["dans_15"] += a["eta_min"] <= 15
        p["dans_30"] += a["eta_min"] <= 30
    charge = sorted(par_aeroport.values(), key=lambda p: (-p["dans_30"], -p["total"]))[:15]
    modele = None
    if MLFLOW_DB.exists():
        with _mlflow() as db:
            run = db.execute('''SELECT r.run_uuid FROM runs r JOIN experiments e ON e.experiment_id = r.experiment_id
                                WHERE e.name = 'skypulse_eta' AND r.status = 'FINISHED'
                                ORDER BY r.start_time DESC LIMIT 1''').fetchone()
            if run:
                metriques = {r["key"]: r["value"] for r in db.execute(
                    "SELECT key, value FROM latest_metrics WHERE run_uuid = ?", (run["run_uuid"],))}
                fichier = MLFLOW_ARTIFACTS / run["run_uuid"] / "artifacts" / "infos.json"
                infos = json.loads(fichier.read_text()) if fichier.exists() else {}
                modele = {"run_id": run["run_uuid"], "metriques": metriques, "donnees": infos.get("donnees"),
                          "test": infos.get("test"), "importance": infos.get("importance", [])[:8],
                          "entraine_le": infos.get("entraine_le")}
    age = (datetime.now(timezone.utc).replace(tzinfo=None) - releve).total_seconds() if releve else None
    try:   # précision mesurée sur les atterrissages réellement observés (evaluer_eta.py)
        reel = gold('SELECT * FROM eta_evaluation_heure ORDER BY heure')
    except HTTPException:
        reel = []
    return {"releve": releve, "age_s": age, "avions": avions, "charge": charge, "modele": modele,
            "aeroports": len(par_aeroport), "reel": reel}


# ---------------------------------------------------------------- suivi des avions (gold.trajectoires)

@app.get("/api/suivi")
def suivi():
    """Dernière position de chaque avion de compagnie (dernier relevé), avec son ETA s'il est en approche."""
    def calcul():
        try:
            lignes = gold('''SELECT t.icao24, t.callsign, t.compagnie, t.lat, t.lon, t.altitude_m, t.vitesse_kmh, t.cap,
                                    t.vitesse_verticale_ms, t.au_sol, t.snapshot_time, e.aeroport,
                                    -- ETA du dernier relevé traité (calcul ~1 min, donc souvent le relevé précédent),
                                    -- diminuée du temps écoulé depuis ce relevé
                                    -- (CASE : GREATEST ignore les NULL et renverrait 0 pour les avions sans ETA)
                                    CASE WHEN e.eta_min IS NOT NULL THEN GREATEST(e.eta_min
                                         - EXTRACT(EPOCH FROM (t.snapshot_time - e.snapshot_time)) / 60.0, 0) END AS eta_min
                             FROM trajectoires t
                             LEFT JOIN eta_live e ON e.icao24 = t.icao24
                                  AND e.snapshot_time BETWEEN t.snapshot_time - INTERVAL '5 minutes' AND t.snapshot_time
                             WHERE t.snapshot_time = (SELECT MAX(snapshot_time) FROM trajectoires)''')
        except HTTPException:
            lignes = []
        releve = lignes[0]["snapshot_time"] if lignes else None
        age = (datetime.now(timezone.utc).replace(tzinfo=None) - releve).total_seconds() if releve else None
        cles = ["icao24", "callsign", "compagnie", "lat", "lon", "altitude_m", "vitesse_kmh", "cap", "au_sol", "aeroport", "eta_min"]
        # Format compact (colonnes + lignes) : ~3 000 avions
        return {"releve": releve, "age_s": age, "colonnes": cles, "avions": [[l[c] for c in cles] for l in lignes]}
    return en_cache("suivi", 20, calcul)


# Avion et route prévue : API publique adsbdb (https://www.adsbdb.com, sans clé), mise en cache 12 h.
# La route vient d'une base indexée par indicatif de vol : elle peut être périmée, d'où la vérification
# par la position observée (champ « coherente »).
ADSBDB = os.getenv("ADSBDB_URL", "https://api.adsbdb.com/v0")
_adsbdb: dict[str, tuple[float, dict | None]] = {}


def adsbdb(chemin: str) -> dict | None:
    maintenant = time.time()
    if chemin in _adsbdb and maintenant - _adsbdb[chemin][0] < 12 * 3600:
        return _adsbdb[chemin][1]
    try:
        r = httpx.get(f"{ADSBDB}/{chemin}", timeout=4, headers={"User-Agent": "skypulse-portail"})
        reponse = r.json().get("response") if r.status_code == 200 else None
    except (httpx.HTTPError, ValueError):
        return None                     # panne réseau : pas de mise en cache, on réessaiera
    valeur = reponse if isinstance(reponse, dict) else None   # vol ou avion inconnu : « unknown ... »
    _adsbdb[chemin] = (maintenant, valeur)
    return valeur


def distance_km(lat1, lon1, lat2, lon2) -> float:
    p1, p2, dl = math.radians(lat1), math.radians(lat2), math.radians(lon2 - lon1)
    c = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(min(1, c)))


def aeroports_par_code() -> dict[str, dict]:
    def calcul():
        lignes = gold('SELECT DISTINCT ON ("Origin") "Origin" AS code, airport_name AS nom, city AS ville, '
                      'latitude AS lat, longitude AS lon FROM kpi_airport_monthly '
                      'WHERE latitude IS NOT NULL ORDER BY "Origin", "Year" DESC, "Month" DESC')
        return {l["code"]: l for l in lignes}
    return en_cache("aeroports", 3600, calcul)


def aeroport_proche(lat: float, lon: float, rayon_km: float = 12) -> dict | None:
    meilleur = min(aeroports_par_code().values(), key=lambda a: distance_km(lat, lon, a["lat"], a["lon"]), default=None)
    return meilleur if meilleur and distance_km(lat, lon, meilleur["lat"], meilleur["lon"]) <= rayon_km else None


def infos_vol(icao24: str, callsign: str | None, trace: list[dict]) -> dict:
    """Type d'avion, compagnie, route prévue (adsbdb) vérifiée par la position, départ observé (OpenSky)."""
    avion = (adsbdb(f"aircraft/{icao24}") or {}).get("aircraft")
    route = (adsbdb(f"callsign/{callsign}") or {}).get("flightroute") if callsign else None
    dernier = trace[-1]
    infos = {"avion": None, "compagnie": None, "numero_vol": None, "route": None, "depart_observe": None}
    if avion:
        infos["avion"] = {"modele": f'{avion.get("manufacturer") or ""} {avion.get("type") or ""}'.strip(),
                          "type_oaci": avion.get("icao_type"), "immatriculation": avion.get("registration"),
                          "proprietaire": avion.get("registered_owner")}
    if route:
        infos["compagnie"] = (route.get("airline") or {}).get("name")
        infos["numero_vol"] = route.get("callsign_iata")
        o, d = route.get("origin") or {}, route.get("destination") or {}
        if o.get("latitude") is not None and d.get("latitude") is not None:
            # Cohérente si l'avion est dans l'ellipse origine-destination (détour <= 20 % + 150 km)
            direct = distance_km(o["latitude"], o["longitude"], d["latitude"], d["longitude"])
            via = (distance_km(o["latitude"], o["longitude"], dernier["lat"], dernier["lon"])
                   + distance_km(dernier["lat"], dernier["lon"], d["latitude"], d["longitude"]))
            def fmt(a):
                return {"code": a.get("iata_code"), "nom": a.get("name"), "ville": a.get("municipality"),
                        "lat": a.get("latitude"), "lon": a.get("longitude")}
            sur_le_trajet = via <= direct * 1.2 + 150
            # ... et dans le bon sens : plus proche de la destination qu'il y a ~20 min (vols retour au même numéro)
            avant = [p for p in trace if not p["au_sol"]
                     and (dernier["snapshot_time"] - p["snapshot_time"]).total_seconds() >= 1200]
            dans_le_sens = True
            if avant and not dernier["au_sol"]:
                p = avant[-1]
                dans_le_sens = (distance_km(dernier["lat"], dernier["lon"], d["latitude"], d["longitude"])
                                < distance_km(p["lat"], p["lon"], d["latitude"], d["longitude"]))
            infos["route"] = {"origine": fmt(o), "destination": fmt(d), "coherente": sur_le_trajet and dans_le_sens,
                              "sens_inverse": sur_le_trajet and not dans_le_sens, "distance_km": round(direct)}
    # Départ observé : dernier point au sol avant le décollage le plus récent, s'il est dans l'historique (3 h)
    for i in range(len(trace) - 1, 0, -1):
        if trace[i - 1]["au_sol"] and not trace[i]["au_sol"]:
            a = aeroport_proche(trace[i - 1]["lat"], trace[i - 1]["lon"])
            if a:
                infos["depart_observe"] = {"code": a["code"], "nom": a["nom"], "ville": a["ville"],
                                           "heure": trace[i - 1]["snapshot_time"]}
            break
    return infos


@app.get("/api/suivi/{icao24}")
def suivi_avion(icao24: str):
    """Trajectoire d'un avion sur les dernières heures (gold.trajectoires) et sa prédiction d'arrivée."""
    if not icao24.isalnum() or len(icao24) > 16:
        raise HTTPException(400, "identifiant invalide")
    points = gold('''SELECT snapshot_time, lat, lon, altitude_m, vitesse_kmh, cap, vitesse_verticale_ms, au_sol, callsign, compagnie
                     FROM trajectoires WHERE icao24 = %(i)s ORDER BY snapshot_time''', {"i": icao24})
    if not points:
        raise HTTPException(404, "avion absent des dernières heures")
    try:
        eta = gold('''SELECT aeroport, dist_km, eta_min, eta_naif_min, heure_atterrissage_prevue
                      FROM eta_live WHERE icao24 = %(i)s''', {"i": icao24})
    except HTTPException:
        eta = []
    dernier = points[-1]
    if eta:
        eta[0]["aeroport_infos"] = aeroports_par_code().get(eta[0]["aeroport"])
    return {"icao24": icao24, "callsign": dernier["callsign"], "compagnie": dernier["compagnie"], "dernier": dernier,
            "eta": eta[0] if eta else None, "infos": infos_vol(icao24, dernier["callsign"], points),
            "trace": [[p["snapshot_time"], p["lat"], p["lon"], p["altitude_m"], p["vitesse_kmh"], p["au_sol"]] for p in points]}


# ---------------------------------------------------------------- temps réel (Prometheus)

async def prom_instant(client: httpx.AsyncClient, requete: str) -> float | None:
    try:
        r = await client.get(f"{PROMETHEUS}/api/v1/query", params={"query": requete})
        res = r.json()["data"]["result"]
        return float(res[0]["value"][1]) if res else None
    except (httpx.HTTPError, KeyError, ValueError, IndexError):
        return None


async def prom_serie(client: httpx.AsyncClient, requete: str, debut: float, fin: float, pas: int) -> list:
    try:
        r = await client.get(f"{PROMETHEUS}/api/v1/query_range",
                             params={"query": requete, "start": debut, "end": fin, "step": pas})
        res = r.json()["data"]["result"]
        return [{"x": float(t) * 1000, "y": float(v)} for t, v in res[0]["values"]] if res else []
    except (httpx.HTTPError, KeyError, ValueError, IndexError):
        return []


@app.get("/api/temps-reel")
async def temps_reel(heures: int = Query(6, ge=1, le=48)):
    fin = time.time()
    debut = fin - heures * 3600
    pas = max(30, heures * 3600 // 240)
    async with httpx.AsyncClient(timeout=5) as c:
        instant = await asyncio.gather(
            prom_instant(c, 'opensky_avions_suivis{etat="en_vol"}'),
            prom_instant(c, 'opensky_avions_suivis{etat="au_sol"}'),
            prom_instant(c, "opensky_credits_restants"),
            prom_instant(c, "time() - opensky_instantane_timestamp"),
            prom_instant(c, "time() - streaming_dernier_lot_timestamp"),
            prom_instant(c, "streaming_latence_secondes"),
            prom_instant(c, "sum(kafka_topic_partition_current_offset{topic=\"opensky-states\"})"),
            prom_instant(c, "sum(streaming_offset_traite)"),
            prom_instant(c, "increase(opensky_erreurs_api_total[1h])"),
            prom_instant(c, "sum(rate(streaming_messages_traites_total[10m]))"),
        )
        series = await asyncio.gather(
            prom_serie(c, 'opensky_avions_suivis{etat="en_vol"}', debut, fin, pas),
            prom_serie(c, 'opensky_avions_suivis{etat="au_sol"}', debut, fin, pas),
            prom_serie(c, "sum(rate(streaming_messages_traites_total[10m]))", debut, fin, pas),
            prom_serie(c, "streaming_latence_secondes", debut, fin, pas),
            prom_serie(c, "opensky_credits_restants", debut, fin, pas),
        )
    en_vol, au_sol, credits, age_tour, age_lot, latence, offset_kafka, offset_traite, erreurs, debit = instant
    retard = offset_kafka - offset_traite if offset_kafka is not None and offset_traite is not None else None
    return {
        "avions": (en_vol or 0) + (au_sol or 0) if en_vol is not None else None, "en_vol": en_vol, "au_sol": au_sol,
        "credits": credits, "age_tour_s": age_tour, "age_lot_s": age_lot,
        "latence_s": latence, "messages_en_attente": retard, "erreurs_api_1h": erreurs, "debit_msg_s": debit,
        "series": {"en_vol": series[0], "au_sol": series[1], "debit": series[2], "latence": series[3], "credits": series[4]},
        "heures": heures,
    }


# ---------------------------------------------------------------- plateforme

async def sonder(client: httpx.AsyncClient, url: str) -> tuple[str, str]:
    t0 = time.perf_counter()
    try:
        r = await client.get(url)
        ms = (time.perf_counter() - t0) * 1000
        if r.status_code < 400:
            return "ok", f"{ms:.0f} ms"
        return "erreur", f"HTTP {r.status_code}"
    except httpx.HTTPError as e:
        return "hors_ligne", e.__class__.__name__


@app.get("/api/sante")
async def sante():
    async with httpx.AsyncClient(timeout=4) as c:
        resultats = await asyncio.gather(*(sonder(c, url) for _, _, _, url, _ in SERVICES))
        try:
            cibles = (await c.get(f"{PROMETHEUS}/api/v1/targets")).json()["data"]["activeTargets"]
        except (httpx.HTTPError, KeyError, ValueError):
            cibles = []
    services = [{"cle": cle, "nom": nom, "role": role, "statut": s, "detail": d, "lien": LIENS.get(lien)}
                for (cle, nom, role, _, lien), (s, d) in zip(SERVICES, resultats)]
    try:
        with psycopg.connect(GOLD_DSN, connect_timeout=3) as conn:
            conn.execute("SELECT 1")
        services.append({"cle": "postgres", "nom": "Postgres Gold", "role": "Tables du dashboard", "statut": "ok",
                         "detail": "connexion OK", "lien": None})
    except psycopg.Error as e:
        services.append({"cle": "postgres", "nom": "Postgres Gold", "role": "Tables du dashboard",
                         "statut": "hors_ligne", "detail": e.__class__.__name__, "lien": None})
    etat = {t["labels"].get("job"): t for t in cibles}
    for job, (nom, role, lien) in CIBLES.items():
        t = etat.get(job)
        statut = "inconnu" if t is None else ("ok" if t["health"] == "up" else "hors_ligne")
        detail = "non surveillé" if t is None else (t.get("lastError") or "métriques reçues")[:80]
        services.append({"cle": job, "nom": nom, "role": role, "statut": statut, "detail": detail,
                         "lien": LIENS.get(lien) if lien else None})
    return {"services": services, "verifie_a": datetime.now(timezone.utc).isoformat()}


@app.get("/api/airflow")
async def airflow():
    if not AIRFLOW_PASSWORD:
        return {"erreur": "AIRFLOW_PORTAIL_PASSWORD absent de .env", "dags": []}
    async with httpx.AsyncClient(timeout=8, base_url=AIRFLOW) as c:
        try:
            jeton = (await c.post("/auth/token", json={"username": AIRFLOW_USER, "password": AIRFLOW_PASSWORD})
                     ).json().get("access_token")
            if not jeton:
                return {"erreur": "Connexion à Airflow refusée (compte portail)", "dags": []}
            c.headers["Authorization"] = f"Bearer {jeton}"
            dags = (await c.get("/api/v2/dags", params={"limit": 50})).json().get("dags", [])

            async def executions(dag_id):
                r = await c.get(f"/api/v2/dags/{dag_id}/dagRuns", params={"limit": 8, "order_by": "-run_after"})
                return r.json().get("dag_runs", [])
            runs = await asyncio.gather(*(executions(d["dag_id"]) for d in dags))
        except (httpx.HTTPError, ValueError) as e:
            return {"erreur": f"Airflow injoignable : {e.__class__.__name__}", "dags": []}
    return {"dags": [{
        "id": d["dag_id"], "description": d.get("description"), "en_pause": d.get("is_paused"),
        "planification": d.get("timetable_summary") or d.get("timetable_description"),
        "prochaine": d.get("next_dagrun_run_after"), "tags": [t["name"] for t in d.get("tags", [])],
        "executions": [{"id": r["dag_run_id"], "etat": r["state"], "debut": r.get("start_date"),
                        "fin": r.get("end_date"), "type": r.get("run_type")} for r in rs],
    } for d, rs in zip(dags, runs)]}


@app.get("/api/alertes")
async def alertes():
    """Toutes les alertes en cours, de toutes les sources : Prometheus, Airflow, dérive du modèle, santé des services."""
    liste: list[dict] = []
    async with httpx.AsyncClient(timeout=5) as c:
        try:
            for a in (await c.get(f"{PROMETHEUS}/api/v1/alerts")).json()["data"]["alerts"]:
                if a.get("state") != "firing":
                    continue
                critique = a["labels"].get("severite") == "critique"
                liste.append({"niveau": "critique" if critique else "attention", "source": "Prometheus",
                              "titre": a["labels"].get("alertname", "alerte"),
                              "detail": a.get("annotations", {}).get("resume", ""), "depuis": a.get("activeAt"),
                              "lien": "#/temps-reel"})
        except (httpx.HTTPError, KeyError, ValueError):
            liste.append({"niveau": "attention", "source": "Portail", "titre": "Prometheus injoignable",
                          "detail": "Les alertes du flux temps réel ne peuvent pas être vérifiées.", "lien": "#/plateforme"})
    try:
        flux = await airflow()
        for d in flux.get("dags", []):
            r = d["executions"][0] if d["executions"] else None
            if not d["en_pause"] and r and r["etat"] == "failed":
                liste.append({"niveau": "critique", "source": "Airflow", "titre": f"Échec du DAG {d['id']}",
                              "detail": f"Dernière exécution en échec ({r['id']}).", "depuis": r.get("debut"),
                              "lien": "#/plateforme"})
    except Exception:  # noqa: BLE001 - une source indisponible ne bloque pas les autres
        pass
    try:
        derive = gold('''SELECT feature FROM drift_metrics
                         WHERE alerte AND prediction_time = (SELECT MAX(prediction_time) FROM drift_metrics)''')
        if derive:
            liste.append({"niveau": "attention", "source": "Modèle", "titre": "Dérive des données",
                          "detail": f"{len(derive)} variable(s) en alerte : " + ", ".join(r["feature"] for r in derive[:4]),
                          "lien": "#/modele"})
    except HTTPException:
        pass
    etat = await sante()
    for s in etat["services"]:
        if s["statut"] == "hors_ligne":
            # Déjà signalé par Prometheus pour les services du flux : pas de doublon
            if s["cle"] in ("opensky_producer", "spark_streaming") and any(a["source"] == "Prometheus" for a in liste):
                continue
            liste.append({"niveau": "critique", "source": "Plateforme", "titre": f"{s['nom']} hors ligne",
                          "detail": s["detail"], "lien": "#/plateforme"})
    liste.sort(key=lambda a: a["niveau"] != "critique")
    return {"alertes": liste, "verifie_a": datetime.now(timezone.utc).isoformat()}


app.mount("/static", StaticFiles(directory=STATIC), name="static")
