"""
Étape F — Contrôles qualité de la table Silver bts_flights avec Great Expectations.

Crée (ou met à jour) la suite bts_silver_suite et le checkpoint silver_bts_checkpoint,
lance les contrôles et génère le rapport HTML (Data Docs).
Renvoie le code 1 si un contrôle échoue, pour arrêter le pipeline.

Great Expectations 1.x n'a plus de ligne de commande : ce script remplace
« great_expectations checkpoint run silver_bts_checkpoint ».

Usage : python scripts/validate_silver.py
"""
import json
import os
import sys
from pathlib import Path

# Pas d'envoi de statistiques d'utilisation à Great Expectations
os.environ["GX_ANALYTICS_ENABLED"] = "false"

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "spark_jobs"))
from common import build_spark, lake_path  # noqa: E402

import great_expectations as gx  # noqa: E402
import great_expectations.expectations as gxe  # noqa: E402

GX_DIR = ROOT / "great_expectations"
SUITE = "bts_silver_suite"
CHECKPOINT = "silver_bts_checkpoint"
CLE = ["FlightDate", "Flight_Number_Reporting_Airline", "Reporting_Airline", "Origin"]
COLONNES = [*CLE, "Dest", "Tail_Number", "DepDelay", "DepDel15", "TimeOfDay"]


def regles() -> list:
    return [
        # Demandées par le cahier des charges
        *[gxe.ExpectColumnValuesToNotBeNull(column=c)
          for c in ("FlightDate", "Origin", "Dest", "Reporting_Airline")],
        # Les valeurs nulles (vols annulés) sont ignorées par ces deux règles
        gxe.ExpectColumnValuesToBeInSet(column="DepDel15", value_set=[0, 1]),
        # mostly : 230 vols réels dépassent 2 000 min de retard (voir le dictionnaire)
        gxe.ExpectColumnValuesToBeBetween(column="DepDelay", min_value=-100, max_value=2000, mostly=0.9999),
        gxe.ExpectColumnValuesToMatchRegex(column="Origin", regex="^[A-Z]{3}$"),
        gxe.ExpectTableRowCountToBeBetween(min_value=10_000_000, max_value=20_000_000),
        # Ajoutées : garanties du job Bronze vers Silver
        gxe.ExpectColumnValuesToMatchRegex(column="Dest", regex="^[A-Z]{3}$"),
        gxe.ExpectColumnValuesToNotBeNull(column="Tail_Number"),
        gxe.ExpectColumnValuesToBeInSet(
            column="TimeOfDay", value_set=["Morning", "Afternoon", "Evening", "Night"]),
        gxe.ExpectCompoundColumnsToBeUnique(column_list=CLE),
    ]


def a_jour(context) -> bool:
    """Vrai si la suite enregistrée contient déjà exactement les règles de regles()."""
    def contenu(expectations):
        return sorted(json.dumps(e.configuration.to_json_dict() | {"id": None}, sort_keys=True)
                      for e in expectations)

    noms = {s.name for s in context.suites.all()}, {c.name for c in context.checkpoints.all()}
    return (SUITE in noms[0] and CHECKPOINT in noms[1]
            and contenu(context.suites.get(SUITE).expectations) == contenu(regles()))


def valider(df, gx_dir: Path = GX_DIR):
    """Lance le checkpoint sur df. Renvoie (résultat, contexte)."""
    context = gx.get_context(mode="file", context_root_dir=str(gx_dir))
    # Réutiliser la configuration existante évite de générer de nouveaux identifiants
    # (et donc de faux changements dans Git) à chaque lancement.
    checkpoint = context.checkpoints.get(CHECKPOINT) if a_jour(context) else configurer(context)
    return checkpoint.run(batch_parameters={"dataframe": df}), context


def configurer(context) -> gx.Checkpoint:
    source = context.data_sources.add_or_update_spark("silver", persist=False)
    batch = source.add_dataframe_asset("bts_flights").add_batch_definition_whole_dataframe("table_complete")

    suite = context.suites.add_or_update(gx.ExpectationSuite(name=SUITE, expectations=regles()))
    validation = context.validation_definitions.add_or_update(
        gx.ValidationDefinition(name="silver_bts_validation", data=batch, suite=suite))
    return context.checkpoints.add_or_update(
        gx.Checkpoint(name=CHECKPOINT, validation_definitions=[validation],
                      actions=[gx.checkpoint.UpdateDataDocsAction(name="data_docs")]))


def afficher(resultat) -> None:
    for r in next(iter(resultat.run_results.values())).results:
        args = r.expectation_config.kwargs
        cible = args.get("column") or ", ".join(args.get("column_list", [])) or "table"
        detail = ""
        if r.result.get("unexpected_count"):
            detail = f"  ({r.result['unexpected_count']:,} valeurs hors règle)"
        elif "observed_value" in r.result:
            detail = f"  ({r.result['observed_value']:,})"
        print(f"  {'OK   ' if r.success else 'ECHEC'} {r.expectation_config.type} [{cible}]{detail}")


def main() -> int:
    spark = build_spark("validate_silver")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        df = spark.read.format("delta").load(lake_path("silver", "bts_flights")).select(*COLONNES)
        resultat, context = valider(df)
    finally:
        spark.stop()

    print(f"\n=== {SUITE} ===")
    afficher(resultat)
    print(f"\nRésultat : {'SUCCÈS' if resultat.success else 'ÉCHEC'}")
    for site in context.get_docs_sites_urls():
        print("Rapport HTML :", site["site_url"])
    return 0 if resultat.success else 1


if __name__ == "__main__":
    sys.exit(main())
