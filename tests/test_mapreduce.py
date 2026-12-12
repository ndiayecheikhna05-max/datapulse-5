"""Tests unitaires pour le job MapReduce comparatif (B5)."""
from __future__ import annotations

import pytest

pytest.importorskip("pyspark")

from mapreduce.mapper import parse_line
from mapreduce.reducer import reduce_lines
from mapreduce.spark_pluie_moyenne import compute_spark_pluie_moyenne


def test_mapreduce_et_spark_donnent_meme_resultat(spark):
    csv_rows = [
        ("Dakar", "2025-08-01T10:00:00Z", 4.0),
        ("Dakar", "2025-08-02T10:00:00Z", 8.0),
        ("Kolda", "2025-08-01T12:00:00Z", 15.0),
    ]
    mapped = []
    for reg, ts, pluie in csv_rows:
        parsed = parse_line(f"{reg},{ts},{pluie}")
        assert parsed is not None
        mapped.append(f"{parsed[0]}|{parsed[1]}\t{parsed[2]}")
    mapped.sort()
    mr = {(r, m): v for r, m, v in reduce_lines(mapped)}

    df = spark.createDataFrame(csv_rows, ["region", "ts_event", "precipitation_mm"])
    sp = {(r.region, r.mois): r.pluie_moyenne_mm for r in compute_spark_pluie_moyenne(df).collect()}

    assert mr == sp
    assert mr[("Dakar", "2025-08")] == 6.0
    assert mr[("Kolda", "2025-08")] == 15.0
