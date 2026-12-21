"""
Outils communs aux DAG SkyPulse : exécuter un script du projet selon l'interrupteur mode_execution.

Variable Airflow « mode_execution » (Admin > Variables) :
  - bureau (défaut) : le script tourne sur le PC de calcul (32 Go, GPU) en SSH via Tailscale,
    sur son propre lakehouse ; les logs remontent en direct dans Airflow ;
  - local : le script tourne dans le conteneur Airflow sur MinIO (mémoire limitée : un mois à la fois).
Repli si le PC bureau n'est pas disponible (ex. jour de la soutenance) : passer la variable à local.
"""
import logging
import os
import stat
import subprocess
from pathlib import Path, PurePosixPath

from airflow.exceptions import AirflowException
from airflow.sdk import Variable

log = logging.getLogger(__name__)

MODES = ("bureau", "local")
CONNEXION_BUREAU = "bureau_ssh"
PROJET_LOCAL = Path(os.environ.get("SKYPULSE_HOME", "/opt/skypulse"))
JOBS_PYTHON = os.environ.get("JOBS_PYTHON", "python")

# Fichiers du projet recopiés sur le PC bureau avant chaque exécution (il n'a pas accès à GitHub)
CODE_A_SYNCHRONISER = ["spark_jobs/*.py", "scripts/*.py", "great_expectations/great_expectations.yml",
                       "great_expectations/expectations/*.json", "great_expectations/checkpoints/*.json",
                       "great_expectations/validation_definitions/*.json"]
# Tables Gold légères recopiées du PC bureau vers MinIO pour le dashboard (Superset)
TABLES_RAPATRIEES = ["kpi_carrier_monthly", "kpi_airport_monthly", "kpi_route_monthly", "kpi_daily",
                     "kpi_weekday_hour", "kpi_delay_causes", "predictions_live", "drift_metrics"]


def mode_execution() -> str:
    mode = Variable.get("mode_execution", default="bureau").strip().lower()
    if mode not in MODES:
        raise AirflowException(f"Variable mode_execution = {mode!r} : valeurs possibles {MODES}")
    return mode


def lancer_script(script: str, *args: str, toujours_local: bool = False) -> None:
    """Lance `python <script> <args>` selon le mode ; échoue (tâche rouge) si le code de sortie n'est pas 0.
    toujours_local : le script lit MinIO / écrit dans un conteneur local, il tourne donc ici dans les deux modes."""
    mode = "local" if toujours_local else mode_execution()
    log.info("Mode %s : %s %s", mode, script, " ".join(args))
    code = _lancer_local(script, args) if mode == "local" else _lancer_bureau(script, args)
    if code != 0:
        raise AirflowException(f"{script} a échoué (code de sortie {code}, mode {mode})")


def _lancer_local(script: str, args: tuple) -> int:
    env = os.environ | {"PYTHONUNBUFFERED": "1", "MLFLOW_DISABLE_AGENT_HINT": "1"}
    proc = subprocess.Popen([JOBS_PYTHON, script, *args], cwd=PROJET_LOCAL, env=env, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, errors="replace")
    for ligne in proc.stdout:
        log.info(ligne.rstrip())
    return proc.wait()


def _client_ssh():
    from airflow.providers.ssh.hooks.ssh import SSHHook
    return SSHHook(ssh_conn_id=CONNEXION_BUREAU).get_conn()


def _projet_bureau() -> str:
    projet = os.environ.get("BUREAU_PROJET", "").rstrip("/")
    if not projet:
        raise AirflowException("BUREAU_PROJET absent de .env : impossible d'utiliser le mode bureau")
    return projet


def _lancer_bureau(script: str, args: tuple) -> int:
    projet = _projet_bureau().replace("/", "\\")
    script_win = script.replace("/", "\\")
    arguments = " ".join(f'"{a}"' if " " in a else a for a in args)
    # Le shell SSH du PC bureau est cmd.exe ; Java, Hadoop et le venv y sont déjà configurés
    commande = (f'cd /d "{projet}" && set PYTHONUNBUFFERED=1&& set PYTHONIOENCODING=utf-8&& '
                f'set MLFLOW_DISABLE_AGENT_HINT=1&& venv\\Scripts\\python.exe {script_win} {arguments}')
    with _client_ssh() as client:
        canal = client.get_transport().open_session()
        canal.set_combine_stderr(True)
        canal.exec_command(commande)
        flux = canal.makefile("rb")
        for ligne in iter(flux.readline, b""):
            log.info(ligne.decode("utf-8", errors="replace").rstrip())
        return canal.recv_exit_status()


def synchroniser_code() -> None:
    """Mode bureau : recopie le code du projet sur le PC bureau (même version que celle d'Airflow)."""
    if mode_execution() != "bureau":
        log.info("Mode local : rien à recopier")
        return
    racine = PurePosixPath("/" + _projet_bureau())
    fichiers = sorted({f for motif in CODE_A_SYNCHRONISER for f in PROJET_LOCAL.glob(motif)})
    with _client_ssh() as client, client.open_sftp() as sftp:
        for f in fichiers:
            relatif = f.relative_to(PROJET_LOCAL).as_posix()
            dossier = racine / PurePosixPath(relatif).parent
            try:
                sftp.stat(str(dossier))
            except FileNotFoundError:
                sftp.mkdir(str(dossier))
            sftp.put(str(f), str(racine / relatif))
    log.info("%d fichiers recopiés sur le PC bureau (%s)", len(fichiers), racine)


def rapatrier_gold() -> None:
    """Mode bureau : recopie les tables Gold légères du PC bureau vers MinIO (lues par Superset)."""
    if mode_execution() != "bureau":
        log.info("Mode local : les tables Gold sont déjà dans MinIO")
        return
    import boto3
    s3 = boto3.client("s3", endpoint_url=os.environ["MINIO_ENDPOINT"],
                      aws_access_key_id=os.environ["MINIO_ROOT_USER"],
                      aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"])
    gold = PurePosixPath("/" + _projet_bureau()) / "data" / "gold"
    with _client_ssh() as client, client.open_sftp() as sftp:
        for table in TABLES_RAPATRIEES:
            fichiers = list(_parcourir(sftp, gold / table))
            if not fichiers:
                log.warning("%s absente du PC bureau : ignorée", table)
                continue
            # La copie remplace entièrement la table dans MinIO (fichiers Delta + journal _delta_log)
            anciens = s3.list_objects_v2(Bucket="lakehouse", Prefix=f"gold/{table}/").get("Contents", [])
            if anciens:
                s3.delete_objects(Bucket="lakehouse", Delete={"Objects": [{"Key": o["Key"]} for o in anciens]})
            taille = 0
            for distant in fichiers:
                cle = f"gold/{table}/{distant.relative_to(gold / table)}"
                with sftp.open(str(distant), "rb") as src:
                    src.prefetch()
                    s3.upload_fileobj(src, "lakehouse", cle)
                taille += sftp.stat(str(distant)).st_size
            log.info("%-20s %4d fichiers (%.1f Mo) -> s3://lakehouse/gold/%s", table, len(fichiers), taille / 1e6, table)


def _parcourir(sftp, dossier: PurePosixPath):
    try:
        entrees = sftp.listdir_attr(str(dossier))
    except FileNotFoundError:
        return
    for e in entrees:
        chemin = dossier / e.filename
        if stat.S_ISDIR(e.st_mode):
            yield from _parcourir(sftp, chemin)
        # .part-xxx.parquet.crc : sommes de contrôle propres au disque local de Hadoop, inutiles sur S3
        elif not (e.filename.startswith(".") and e.filename.endswith(".crc")):
            yield chemin
