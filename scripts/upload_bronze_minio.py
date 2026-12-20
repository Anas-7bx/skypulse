"""
Copie les Parquet Bronze BTS de data/bronze/bts/ vers MinIO (bucket lakehouse).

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
SOURCE = ROOT / "data" / "bronze" / "bts"
BUCKET = "lakehouse"


def main() -> int:
    load_dotenv(ROOT / ".env")
    files = sorted(SOURCE.glob("*.parquet"))
    if not files:
        print(f"ERREUR : aucun Parquet dans {SOURCE}. Lance d'abord scripts/ingest_bts.py")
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

    sent = 0
    for f in files:
        target = f"{BUCKET}/bronze/bts/{f.name}"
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

    print(f"\n{len(files)} fichiers dans {BUCKET}/bronze/bts/ ({sent} envoyés)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
