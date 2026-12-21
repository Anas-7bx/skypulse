"""
Étape V : contrôle d'accès par rôles (RBAC) dans Superset, 3 rôles.

  Admin              rôle intégré : tout (utilisateurs, bases, dashboards). Compte admin.
  SkyPulse Analyste  consulte les dashboards, crée ses propres graphiques, interroge la base
                     « SkyPulse Gold » dans SQL Lab (lecture seule côté Postgres : gold_lecture).
  SkyPulse Lecteur   consulte les dashboards et filtre, sans rien créer ni modifier, sans SQL Lab.

Les rôles sont construits à partir des rôles intégrés de Superset (Gamma, sql_lab) plus l'accès à
la seule base « SkyPulse Gold ». Le script crée aussi un utilisateur de démonstration par rôle
(analyste, lecteur ; mots de passe SUPERSET_ANALYSTE_PASSWORD et SUPERSET_LECTEUR_PASSWORD dans
.env), puis vérifie ce que chacun peut faire. Il peut être relancé sans créer de doublon.

Usage : python superset/roles.py
"""
import sys
from pathlib import Path

import requests
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]
ENV = dotenv_values(ROOT / ".env")
URL = ENV.get("SUPERSET_URL") or "http://127.0.0.1:8089"
BASE = "SkyPulse Gold"
SLUG = "suivi-retards-vols"

# Permissions de Gamma retirées au lecteur : toute création, modification, suppression ou export
MOTS_INTERDITS_LECTEUR = ("write", "add", "edit", "delete", "import", "export", "save", "copy", "post",
                          "put", "share", "favstar", "tag", "annotation", "sql", "query")
# Les lectures de requêtes indispensables à l'affichage d'un graphique restent autorisées
EXCEPTIONS_LECTEUR = {("can_read", "Query"), ("can_query", "Api"), ("can_query_form_data", "Api")}

UTILISATEURS = {
    "analyste": ("SkyPulse Analyste", "SUPERSET_ANALYSTE_PASSWORD"),
    "lecteur": ("SkyPulse Lecteur", "SUPERSET_LECTEUR_PASSWORD"),
}


def session(utilisateur: str, mot_de_passe: str) -> requests.Session:
    s = requests.Session()
    r = s.post(f"{URL}/api/v1/security/login", json={
        "username": utilisateur, "password": mot_de_passe, "provider": "db", "refresh": True})
    r.raise_for_status()
    s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
    s.headers["X-CSRFToken"] = s.get(f"{URL}/api/v1/security/csrf_token/").json()["result"]
    s.headers["Referer"] = URL
    return s


def tout(s, chemin: str) -> list:
    """Parcourt toutes les pages d'une liste de l'API de sécurité."""
    resultats, page = [], 0
    while True:
        r = s.get(f"{URL}/api/v1/security/{chemin}", params={"q": f"(page:{page},page_size:100)"})
        r.raise_for_status()
        lot = r.json()["result"]
        resultats += lot
        if len(lot) < 100:
            return resultats
        page += 1


def permissions_du_role(s, roles: dict, nom: str) -> list:
    r = s.get(f"{URL}/api/v1/security/roles/{roles[nom]}/permissions/")
    r.raise_for_status()
    return r.json()["result"]


def creer_role(s, roles: dict, nom: str, ids: set) -> None:
    if nom not in roles:
        r = s.post(f"{URL}/api/v1/security/roles/", json={"name": nom})
        r.raise_for_status()
        roles[nom] = r.json()["id"]
    r = s.post(f"{URL}/api/v1/security/roles/{roles[nom]}/permissions",
               json={"permission_view_menu_ids": sorted(ids)})
    r.raise_for_status()
    print(f"rôle {nom:18s} {len(ids):3d} permissions")


def main() -> int:
    admin = session("admin", ENV["SUPERSET_ADMIN_PASSWORD"])
    roles = {r["name"]: r["id"] for r in tout(admin, "roles/")}
    paires = tout(admin, "permissions-resources/")
    acces_base = {p["id"] for p in paires
                  if p["permission"]["name"] == "database_access" and p["view_menu"]["name"].startswith(f"[{BASE}]")}
    if not acces_base:
        print(f"Base « {BASE} » introuvable : lancer d'abord superset-init (étape Q)")
        return 1

    gamma = permissions_du_role(admin, roles, "Gamma")
    sql_lab = permissions_du_role(admin, roles, "sql_lab")

    def interdit(p) -> bool:
        cle = (p["permission_name"], p["view_menu_name"])
        texte = (p["permission_name"] + " " + p["view_menu_name"]).lower()
        return cle not in EXCEPTIONS_LECTEUR and any(m in texte for m in MOTS_INTERDITS_LECTEUR)

    creer_role(admin, roles, "SkyPulse Analyste", {p["id"] for p in gamma + sql_lab} | acces_base)
    creer_role(admin, roles, "SkyPulse Lecteur", {p["id"] for p in gamma if not interdit(p)} | acces_base)

    existants = {u["username"]: u["id"] for u in tout(admin, "users/")}
    for nom, (role, cle) in UTILISATEURS.items():
        corps = {"first_name": nom.capitalize(), "last_name": "SkyPulse", "email": f"{nom}@skypulse.local",
                 "active": True, "roles": [roles[role]]}
        if nom in existants:
            r = admin.put(f"{URL}/api/v1/security/users/{existants[nom]}", json=corps)
        else:
            r = admin.post(f"{URL}/api/v1/security/users/", json={**corps, "username": nom, "password": ENV[cle]})
        r.raise_for_status()
        print(f"utilisateur {nom:10s} -> {role}")

    return verifier(admin)


def verifier(admin) -> int:
    """Ce que chaque rôle peut faire : voir le dashboard, lancer un graphique, SQL Lab, créer un graphique."""
    tableau = admin.get(f"{URL}/api/v1/dashboard/{SLUG}").json()["result"]
    graphique = admin.get(f"{URL}/api/v1/dashboard/{SLUG}/charts").json()["result"][0]["id"]
    contexte = admin.get(f"{URL}/api/v1/chart/{graphique}").json()["result"]["query_context"]
    base = next(d["id"] for d in admin.get(f"{URL}/api/v1/database/").json()["result"] if d["database_name"] == BASE)

    attendu = {"admin": (True, True, True, True), "analyste": (True, True, True, True),
               "lecteur": (True, True, False, False)}
    erreurs = 0
    print(f"\n{'utilisateur':12s} {'dashboard':>10s} {'graphique':>10s} {'SQL Lab':>8s} {'créer':>6s}")
    for nom, prevu in attendu.items():
        s = admin if nom == "admin" else session(nom, ENV[UTILISATEURS[nom][1]])
        voir = s.get(f"{URL}/api/v1/dashboard/{tableau['id']}").ok
        donnees = s.post(f"{URL}/api/v1/chart/data", json=__import__("json").loads(contexte)).ok
        sql = s.post(f"{URL}/api/v1/sqllab/execute/", json={
            "database_id": base, "sql": "SELECT 1", "schema": "public", "runAsync": False}).ok
        creation = s.post(f"{URL}/api/v1/chart/", json={
            "slice_name": f"test droits {nom}", "viz_type": "table", "datasource_id": 1,
            "datasource_type": "table", "params": "{}"})
        if creation.ok:
            s.delete(f"{URL}/api/v1/chart/{creation.json()['id']}")
        obtenu = (voir, donnees, sql, creation.ok)
        erreurs += obtenu != prevu
        marque = lambda b: "oui" if b else "non"  # noqa: E731
        print(f"{nom:12s} {marque(voir):>10s} {marque(donnees):>10s} {marque(sql):>8s} {marque(creation.ok):>6s}"
              f"  {'OK' if obtenu == prevu else 'INATTENDU'}")
    return 1 if erreurs else 0


if __name__ == "__main__":
    sys.exit(main())
