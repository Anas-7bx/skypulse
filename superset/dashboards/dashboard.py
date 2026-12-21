"""
Étape R : dashboard Superset « Suivi des retards vols », créé par l'API REST de Superset.

Le dashboard est décrit dans ce fichier (datasets, 9 graphiques, disposition, 3 filtres) au lieu
d'être construit à la souris : il peut être recréé à l'identique sur n'importe quelle installation.

  python superset/dashboards/dashboard.py creer      crée (ou recrée) datasets, graphiques et dashboard
  python superset/dashboards/dashboard.py exporter   export Superset -> superset/dashboards/vols_dashboard.json
  python superset/dashboards/dashboard.py importer   réimporte vols_dashboard.json dans Superset

Connexion : SUPERSET_URL (défaut http://127.0.0.1:8089), utilisateur admin, SUPERSET_ADMIN_PASSWORD
et GOLD_LECTURE_PASSWORD (import) lus dans .env.

Règle de calcul : un taux se recalcule à partir des sommes (sum(vols_retard) / sum(vols_operes)),
jamais par moyenne des taux mensuels (voir docs/data_dictionary.md).
"""
import argparse
import io
import json
import sys
import time
import zipfile
from pathlib import Path

import requests
import yaml
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[2]
ENV = dotenv_values(ROOT / ".env")
URL = ENV.get("SUPERSET_URL") or "http://127.0.0.1:8089"
EXPORT = Path(__file__).with_name("vols_dashboard.json")
BASE = "SkyPulse Gold"
TITRE = "Suivi des retards vols"
SLUG = "suivi-retards-vols"

# ---------------------------------------------------------------- datasets
# Virtuels (requête SQL) : ajoutent une vraie date de mois et le nom des compagnies
DATASETS = {
    "v_carrier_monthly": """
        SELECT *, make_date("Year", "Month", 1) AS mois
        FROM kpi_carrier_monthly""",
    "kpi_airport_monthly": None,
    "kpi_weekday_hour": None,
    "kpi_delay_causes": None,
    # Dernier lancement de predict_upcoming seulement, colonnes renommées pour l'affichage.
    # « Réel » : les données s'arrêtant en 2024, le « live » est simulé (paramètre maintenant du DAG),
    # ce qui permet de comparer chaque prédiction à ce qui s'est vraiment passé.
    "v_predictions_live": """
        SELECT p."CRSDepTime" AS "Départ prévu (local)", c.carrier_name, c.carrier_name AS "Compagnie",
               p."Reporting_Airline" || ' ' || p."Flight_Number_Reporting_Airline" AS "Vol",
               p."Origin" || ' → ' || p."Dest" AS "Trajet",
               p.predicted_delay_proba AS "Probabilité de retard",
               CASE WHEN p.predicted_label = 1 THEN 'retard' ELSE 'à l''heure' END AS "Prédiction",
               CASE p."actual_DepDel15" WHEN 1 THEN 'retard' WHEN 0 THEN 'à l''heure' ELSE 'annulé' END AS "Réel",
               p.model_version AS "Modèle", p.prediction_time
        FROM predictions_live p
        LEFT JOIN (SELECT DISTINCT "Reporting_Airline", carrier_name FROM kpi_carrier_monthly) c
               USING ("Reporting_Airline")
        WHERE p.prediction_time = (SELECT max(prediction_time) FROM predictions_live)""",
}


def metrique(label: str, sql: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label, "hasCustomLabel": True,
            "optionName": "metric_" + "".join(ch for ch in label.lower() if ch.isalnum())}


VOLS = metrique("Vols programmés", "SUM(vols)")
TAUX = metrique("Taux de retard", "SUM(vols_retard) * 1.0 / NULLIF(SUM(vols_operes), 0)")
RETARD = metrique("Retard moyen (min)", "SUM(retard_moyen_min * vols_operes) / NULLIF(SUM(vols_operes), 0)")
MINUTES = metrique("Minutes de retard", "SUM(minutes)")
# Aéroports d'au moins 1 500 vols opérés par mois en moyenne (~50 par jour), quelle que soit la
# période filtrée : évite qu'un petit aéroport avec 3 vols très en retard arrive en tête
GROS_AEROPORTS = 'SUM(vols_operes) / COUNT(DISTINCT "Year" * 100 + "Month") >= 1500'
PROBA = "Probabilité de retard"
COLONNES_PREDICTIONS = ["Départ prévu (local)", "Compagnie", "Vol", "Trajet", PROBA, "Prédiction", "Réel"]

# ---------------------------------------------------------------- graphiques
# cle: (titre, dataset, viz_type, paramètres propres, requête pour query_context)
GRAPHIQUES = {
    "vols": ("Vols programmés", "v_carrier_monthly", "big_number_total",
             {"metric": VOLS, "subheader": "vols, annulations comprises", "y_axis_format": ",d"},
             {"metrics": [VOLS]}),
    "taux": ("Taux de retard global", "v_carrier_monthly", "big_number_total",
             {"metric": TAUX, "subheader": "des vols opérés partis avec 15 min ou plus", "y_axis_format": ".1%"},
             {"metrics": [TAUX]}),
    "evolution": ("Évolution mensuelle du taux de retard", "v_carrier_monthly", "echarts_timeseries_line",
                  {"x_axis": "mois", "time_grain_sqla": "P1M", "metrics": [TAUX], "groupby": [],
                   "y_axis_format": ".1%", "markerEnabled": True, "show_legend": False, "rich_tooltip": True,
                   "x_axis_time_format": "%b %Y", "truncateYAxis": False},
                  {"columns": [{"timeGrain": "P1M", "columnType": "BASE_AXIS", "sqlExpression": "mois",
                                "label": "mois", "expressionType": "SQL"}],
                   "metrics": [TAUX], "orderby": [[{"label": "mois", "sqlExpression": "mois",
                                                     "expressionType": "SQL"}, True]]}),
    "compagnies": ("Top 10 compagnies par taux de retard", "v_carrier_monthly", "echarts_timeseries_bar",
                   {"x_axis": "carrier_name", "metrics": [TAUX], "groupby": [], "orientation": "horizontal",
                    "x_axis_sort": TAUX["label"], "x_axis_sort_asc": False, "row_limit": 10,
                    "y_axis_format": ".1%", "show_value": True, "show_legend": False},
                   {"columns": ["carrier_name"], "metrics": [TAUX], "orderby": [[TAUX, False]], "row_limit": 10}),
    "aeroports": ("Top 10 aéroports par retard moyen (≥ 50 vols/jour)", "kpi_airport_monthly",
                  "echarts_timeseries_bar",
                  {"x_axis": "Origin", "metrics": [RETARD], "groupby": [], "orientation": "horizontal",
                   "x_axis_sort": RETARD["label"], "x_axis_sort_asc": False, "row_limit": 10,
                   "y_axis_format": ".1f", "show_value": True, "show_legend": False,
                   "adhoc_filters": [{"expressionType": "SQL", "clause": "HAVING",
                                      "sqlExpression": GROS_AEROPORTS,
                                      "filterOptionName": "filtre_gros_aeroports"}]},
                  {"columns": ["Origin"], "metrics": [RETARD], "orderby": [[RETARD, False]], "row_limit": 10,
                   "extras": {"having": GROS_AEROPORTS}}),
    "causes": ("Causes des retards (minutes)", "kpi_delay_causes", "pie",
               {"groupby": ["cause"], "metric": MINUTES, "show_labels": True, "label_type": "percent",
                "labels_outside": True, "label_line": True, "show_labels_threshold": 0,
                "number_format": "SMART_NUMBER", "donut": True, "innerRadius": 40, "outerRadius": 60,
                "show_legend": True, "legendOrientation": "bottom", "legendType": "plain", "sort_by_metric": True},
               {"columns": ["cause"], "metrics": [MINUTES], "orderby": [[MINUTES, False]]}),
    "heatmap": ("Taux de retard : jour × heure de départ", "kpi_weekday_hour", "heatmap_v2",
                {"x_axis": "heure_depart", "groupby": "jour_semaine", "metric": TAUX, "row_limit": 1000,
                 "sort_x_axis": "alpha_asc", "sort_y_axis": "alpha_desc", "normalize_across": "heatmap",
                 "linear_color_scheme": "oranges", "y_axis_format": ".0%", "show_legend": True,
                 "show_values": False, "xscale_interval": 1, "yscale_interval": 1, "left_margin": 100},
                {"columns": ["heure_depart", "jour_semaine"], "metrics": [TAUX], "row_limit": 1000}),
    "predictions": ("Prédictions : vols les plus à risque (simulation au 20/12/2024 14:00 UTC)","v_predictions_live", "table",
                    {"query_mode": "raw",
                     "all_columns": COLONNES_PREDICTIONS,
                     "order_by_cols": [json.dumps([PROBA, False])], "row_limit": 100,
                     "table_timestamp_format": "%d/%m/%Y %H:%M", "include_search": True, "page_length": 10,
                     "column_config": {PROBA: {"d3NumberFormat": ".1%", "showCellBars": True}}},
                    {"columns": COLONNES_PREDICTIONS, "orderby": [[PROBA, False]], "row_limit": 100}),
    "carte": ("Retard moyen au départ par État (min)", "kpi_airport_monthly", "country_map",
              {"select_country": "usa", "entity": "state_iso", "metric": RETARD, "linear_color_scheme": "oranges",
               "number_format": ".1f"},
              {"columns": ["state_iso"], "metrics": [RETARD]}),
}

# Disposition : lignes de 12 colonnes, (clé, largeur, hauteur)
LIGNES = [
    [("vols", 3, 30), ("taux", 3, 30), ("evolution", 6, 30)],
    [("compagnies", 6, 55), ("aeroports", 6, 55)],
    [("causes", 5, 60), ("heatmap", 7, 60)],
    [("carte", 6, 70), ("predictions", 6, 70)],
]

# Filtres : (identifiant, nom, colonne, dataset cible, graphiques exclus)
FILTRES = [
    # Les prédictions sont « le présent » (un seul lancement) : pas de filtre année / mois sur elles
    ("annee", "Année", "Year", "v_carrier_monthly", ["predictions"]),
    ("mois", "Mois", "Month", "v_carrier_monthly", ["predictions"]),
    ("compagnie", "Compagnie", "carrier_name", "v_carrier_monthly", ["aeroports", "carte"]),
]


# ---------------------------------------------------------------- API
class Superset:
    def __init__(self):
        self.s = requests.Session()
        r = self.s.post(f"{URL}/api/v1/security/login", json={
            "username": "admin", "password": ENV["SUPERSET_ADMIN_PASSWORD"], "provider": "db", "refresh": True})
        r.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        self.s.headers["X-CSRFToken"] = self.get("security/csrf_token/")["result"]
        self.s.headers["Referer"] = URL

    def _verifier(self, r):
        if not r.ok:
            raise RuntimeError(f"{r.request.method} {r.url} -> {r.status_code} {r.text[:500]}")
        return r.json() if r.content and "json" in r.headers.get("content-type", "") else r

    def get(self, chemin, **kw):
        return self._verifier(self.s.get(f"{URL}/api/v1/{chemin}", **kw))

    def post(self, chemin, **kw):
        return self._verifier(self.s.post(f"{URL}/api/v1/{chemin}", **kw))

    def put(self, chemin, **kw):
        return self._verifier(self.s.put(f"{URL}/api/v1/{chemin}", **kw))

    def delete(self, chemin):
        return self._verifier(self.s.delete(f"{URL}/api/v1/{chemin}"))

    def chercher(self, ressource, colonne, valeur):
        q = f"(filters:!((col:{colonne},opr:eq,value:'{valeur}')),page_size:100)"
        return self.get(f"{ressource}/", params={"q": q})["result"]


def id_base(api) -> int:
    for d in api.get("database/")["result"]:
        if d["database_name"] == BASE:
            return d["id"]
    raise RuntimeError(f"Base « {BASE} » absente : lancer d'abord superset-init (étape Q)")


def creer(api) -> None:
    base = id_base(api)

    # 1. Supprimer l'ancien dashboard et ses graphiques (le script peut être relancé)
    for d in api.chercher("dashboard", "slug", SLUG):
        anciens = api.get(f"dashboard/{d['id']}/charts")["result"]
        api.delete(f"dashboard/{d['id']}")
        for c in anciens:  # y compris les graphiques renommés depuis
            api.delete(f"chart/{c['id']}")
    for titre, *_ in GRAPHIQUES.values():
        for c in api.chercher("chart", "slice_name", titre):
            api.delete(f"chart/{c['id']}")

    # 2. Datasets : créés ou mis à jour, puis colonnes relues depuis Postgres
    ids = {}
    for nom, sql in DATASETS.items():
        existants = [d for d in api.chercher("dataset", "table_name", nom) if d["database"]["id"] == base]
        corps = {"database": base, "schema": "public", "table_name": nom}
        if sql:
            corps["sql"] = " ".join(sql.split())
        if existants:
            ids[nom] = existants[0]["id"]
            if sql:
                api.put(f"dataset/{ids[nom]}", json={"sql": corps["sql"]})
        else:
            ids[nom] = api.post("dataset/", json=corps)["id"]
        api.put(f"dataset/{ids[nom]}/refresh")
        print(f"dataset   {nom:22s} id={ids[nom]}")

    # 3. Graphiques
    graphiques = {}
    for cle, (titre, ds, viz, params, requete) in GRAPHIQUES.items():
        form = {"datasource": f"{ids[ds]}__table", "viz_type": viz, "adhoc_filters": [], **params}
        requete = {"filters": [], "extras": {"having": "", "where": ""}, "row_limit": 10000, **requete}
        contexte = {"datasource": {"id": ids[ds], "type": "table"}, "force": False, "queries": [requete],
                    "form_data": form, "result_format": "json", "result_type": "full"}
        graphiques[cle] = api.post("chart/", json={
            "slice_name": titre, "viz_type": viz, "datasource_id": ids[ds], "datasource_type": "table",
            "params": json.dumps(form), "query_context": json.dumps(contexte)})["id"]
        print(f"graphique {cle:12s} id={graphiques[cle]}  {titre}")

    # 4. Disposition. L'uuid de chaque graphique permet à un import de les replacer au bon endroit
    #    (sans lui, Superset les ajoute en double à la fin du dashboard).
    q = f"(filters:!((col:id,opr:in,value:!({','.join(map(str, graphiques.values()))}))),columns:!(id,uuid),page_size:100)"
    uuids = {c["id"]: c["uuid"] for c in api.get("chart/", params={"q": q})["result"]}
    position = {"DASHBOARD_VERSION_KEY": "v2",
                "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
                "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
                "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": TITRE}}}
    for i, ligne in enumerate(LIGNES, 1):
        rid = f"ROW-{i}"
        position["GRID_ID"]["children"].append(rid)
        position[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                         "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for cle, largeur, hauteur in ligne:
            cid = f"CHART-{cle}"
            position[rid]["children"].append(cid)
            position[cid] = {"type": "CHART", "id": cid, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                             "meta": {"chartId": graphiques[cle], "uuid": uuids[graphiques[cle]],
                                      "width": largeur, "height": hauteur,
                                      "sliceName": GRAPHIQUES[cle][0]}}

    # 5. Filtres natifs (année, mois, compagnie)
    filtres = []
    for fid, nom, colonne, ds, exclus in FILTRES:
        exclus_ids = [graphiques[c] for c in exclus]
        filtres.append({
            "id": f"NATIVE_FILTER-{fid}", "name": nom, "filterType": "filter_select", "type": "NATIVE_FILTER",
            "targets": [{"datasetId": ids[ds], "column": {"name": colonne}}],
            "controlValues": {"multiSelect": True, "enableEmptyFilter": False, "defaultToFirstItem": False,
                              "inverseSelection": False, "searchAllOptions": False},
            "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
            "cascadeParentIds": [], "scope": {"rootPath": ["ROOT_ID"], "excluded": exclus_ids},
            "chartsInScope": [g for g in graphiques.values() if g not in exclus_ids], "tabsInScope": [],
            "description": ""})
    # Pas de color_scheme global : il remplacerait l'échelle de couleur (retard) de la carte
    metadata = {"native_filter_configuration": filtres,
                "refresh_frequency": 0, "cross_filters_enabled": False, "expanded_slices": {},
                "label_colors": {}, "shared_label_colors": [], "timed_refresh_immune_slices": [],
                "default_filters": "{}", "chart_configuration": {}}

    tableau = api.post("dashboard/", json={
        "dashboard_title": TITRE, "slug": SLUG, "published": True,
        "position_json": json.dumps(position), "json_metadata": json.dumps(metadata)})["id"]
    for cid in graphiques.values():
        api.put(f"chart/{cid}", json={"dashboards": [tableau]})
    print(f"dashboard id={tableau} : {URL}/superset/dashboard/{SLUG}/")


def verifier(api) -> int:
    """Exécute la requête de chaque graphique, sans filtre puis avec les filtres du dashboard
    (2024, décembre, Delta Air Lines) qui le concernent : nombre de lignes et durée."""
    tableau = api.chercher("dashboard", "slug", SLUG)
    if not tableau:
        print("dashboard absent")
        return 1
    meta = json.loads(api.get(f"dashboard/{tableau[0]['id']}")["result"]["json_metadata"])
    valeurs = {"Year": [2024], "Month": [12], "carrier_name": ["Delta Air Lines"]}
    erreurs = 0
    for c in api.get(f"dashboard/{tableau[0]['id']}/charts")["result"]:
        contexte = json.loads(api.get(f"chart/{c['id']}")["result"]["query_context"])
        filtres = [{"col": f["targets"][0]["column"]["name"], "op": "IN",
                    "val": valeurs[f["targets"][0]["column"]["name"]]}
                   for f in meta["native_filter_configuration"] if c["id"] not in f["scope"]["excluded"]]
        mesures = []
        for avec in ([], filtres):
            contexte["queries"][0]["filters"] = avec
            debut = time.perf_counter()
            r = api.s.post(f"{URL}/api/v1/chart/data", json={**contexte, "force": True})
            duree = time.perf_counter() - debut
            if not r.ok:
                erreurs += 1
                print(f"ERREUR {c['slice_name']} : {r.text[:300]}")
                break
            n = r.json()["result"][0]["rowcount"]
            erreurs += n == 0
            mesures.append(f"{n:5d} lignes {duree:4.1f} s")
        else:
            noms = ",".join(f["col"] for f in filtres) or "aucun"
            print(f"OK  sans filtre {mesures[0]} | filtré ({noms}) {mesures[1]}  {c['slice_name']}")
    return 1 if erreurs else 0


def exporter(api) -> None:
    tableau = api.chercher("dashboard", "slug", SLUG)[0]["id"]
    r = api.s.get(f"{URL}/api/v1/dashboard/export/", params={"q": f"!({tableau})"})
    r.raise_for_status()
    fichiers = {}
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        for nom in sorted(z.namelist()):
            chemin = nom.split("/", 1)[1]  # retire le dossier racine daté
            fichiers[chemin] = yaml.safe_load(z.read(nom))
    EXPORT.write_text(json.dumps({"format": "export Superset (fichiers YAML du ZIP, en JSON)",
                                  "fichiers": fichiers}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"{len(fichiers)} fichiers exportés -> {EXPORT.relative_to(ROOT)}")


def importer(api) -> None:
    contenu = json.loads(EXPORT.read_text(encoding="utf-8"))["fichiers"]
    tampon = io.BytesIO()
    with zipfile.ZipFile(tampon, "w") as z:
        for chemin, donnees in contenu.items():
            z.writestr(f"vols_dashboard/{chemin}", yaml.safe_dump(donnees, allow_unicode=True, sort_keys=False))
    bases = [c for c in contenu if c.startswith("databases/")]
    api.post("dashboard/import/", files={"formData": ("vols_dashboard.zip", tampon.getvalue(), "application/zip")},
             data={"overwrite": "true",
                   "passwords": json.dumps({b: ENV["GOLD_LECTURE_PASSWORD"] for b in bases})})
    print(f"importé : {URL}/superset/dashboard/{SLUG}/")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["creer", "verifier", "exporter", "importer"])
    action = parser.parse_args().action
    sys.stdout.reconfigure(encoding="utf-8")  # console Windows : accents et « ≥ » des titres
    api = Superset()
    if action == "creer":
        creer(api)
        return verifier(api)
    return {"verifier": verifier, "exporter": exporter, "importer": importer}[action](api) or 0


if __name__ == "__main__":
    sys.exit(main())
