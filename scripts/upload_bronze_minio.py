"""
Copie les Parquet Bronze de data/bronze/ vers MinIO (bucket lakehouse) :
bts/ (obligatoire) et weather/ (si scripts/fetch_weather.py a déjà été lancé).

Relançable : un fichier déjà présent avec la même taille n'est pas renvoyé.

Usage : python scripts/upload_bronze_minio.py
"""
import os
import shutil
import sys
from pathlib import Path

from dotenv import load_dotenv
from pyarrow import fs

ROOT = Path(__file__).resolve().parent.parent
BRONZE = ROOT / "data" / "bronze"
DOSSIERS = ("bts", "weather")   # weather est facultatif
BUCKET = "lakehouse"


def main() -> int:
    load_dotenv(ROOT / ".env")
    if not any((BRONZE / "bts").glob("*.parquet")):
        print(f"ERREUR : aucun Parquet dans {BRONZE / 'bts'}. Lance d'abord scripts/ingest_bts.py")
        return 1

    scheme, _, host = os.environ["MINIO_ENDPOINT"].partition("://")
    s3 = fs.S3FileSystem(
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        endpoint_override=host,
        scheme=scheme,
        region="us-east-1",
        allow_bucket_creation=True,
    )
    s3.create_dir(BUCKET)

    for dossier in DOSSIERS:
        files = sorted((BRONZE / dossier).glob("*.parquet"))
        if not files:
            print(f"{dossier} : aucun Parquet local, ignoré")
            continue
        if envoyer(s3, files, dossier):
            return 1
    return 0


def envoyer(s3: fs.S3FileSystem, files: list[Path], dossier: str) -> int:
    sent = 0
    for f in files:
        target = f"{BUCKET}/bronze/{dossier}/{f.name}"
        size = f.stat().st_size
        if s3.get_file_info(target).size == size:
            print(f"  déjà présent : {f.name}")
            continue
        with f.open("rb") as src, s3.open_output_stream(target) as dst:
            shutil.copyfileobj(src, dst, 8 * 1024 * 1024)
        if s3.get_file_info(target).size != size:
            print(f"ERREUR : taille différente après l'envoi de {f.name}")
            return 1
        sent += 1
        print(f"  envoyé : {f.name} ({size / 1e6:.1f} Mo)")

    print(f"{len(files)} fichiers dans {BUCKET}/bronze/{dossier}/ ({sent} envoyés)\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
