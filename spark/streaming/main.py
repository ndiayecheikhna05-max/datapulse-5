"""Point d'entrée imposé par la plateforme partagée de l'UASZ (service streaming-g5).

La plateforme lance ce fichier avec `spark-submit --master local[1] --driver-memory 512m`.
Le job lui-même est dans streaming_job.py (aussi lancé tel quel par le docker-compose local).
"""
from __future__ import annotations

import sys
from pathlib import Path

# Racine du dépôt dans le chemin Python, au cas où spark-submit ne la fournirait pas.
RACINE = str(Path(__file__).resolve().parents[2])
if RACINE not in sys.path:
    sys.path.insert(0, RACINE)

from spark.streaming.streaming_job import main  # noqa: E402

if __name__ == "__main__":
    main()
