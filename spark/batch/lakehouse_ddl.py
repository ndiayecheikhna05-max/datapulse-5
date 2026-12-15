"""Création des namespaces et tables Iceberg du lakehouse (sql/01_ddl_iceberg.sql).

Le fichier ne contient que des `CREATE ... IF NOT EXISTS` : l'exécuter à chaque run est sans
effet quand les tables existent déjà. Le job bronze -> silver l'applique en premier, pour qu'une
plateforme neuve n'échoue pas sur « TABLE_OR_VIEW_NOT_FOUND ».
"""
from __future__ import annotations

import os
from pathlib import Path

DDL_PATH_DEFAULT = "/opt/datapulse/sql/01_ddl_iceberg.sql"


def sql_statements(texte: str) -> list[str]:
    """Découpe un script SQL en instructions : lignes de commentaire `--` retirées, puis découpe sur `;`."""
    lignes = [ligne for ligne in texte.splitlines() if not ligne.lstrip().startswith("--")]
    return [instr.strip() for instr in "\n".join(lignes).split(";") if instr.strip()]


def ensure_lakehouse_tables(spark, ddl_path: str | None = None) -> int:
    """Exécute le DDL du lakehouse ; renvoie le nombre d'instructions appliquées."""
    chemin = Path(ddl_path or os.getenv("DATAPULSE_DDL", DDL_PATH_DEFAULT))
    instructions = sql_statements(chemin.read_text(encoding="utf-8"))
    for instruction in instructions:
        spark.sql(instruction)
    return len(instructions)
