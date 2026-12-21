from datetime import date, datetime
from decimal import Decimal

from pyspark.sql import functions as F

from src.transformations.comunes import a_decimal, deduplicar, orden_por_actualizacion


def test_deduplicar_conserva_la_version_mas_reciente(spark):
    df = spark.createDataFrame([
        ("POL1", date(2026, 1, 1), datetime(2026, 8, 31), "a"),
        ("POL1", date(2026, 5, 1), datetime(2026, 8, 31), "b"),
        ("POL1", None, datetime(2026, 8, 31), "c"),
        ("POL2", date(2026, 3, 1), datetime(2026, 8, 31), "d"),
    ], "poliza_id string, fecha_actualizacion date, _fecha_ingesta timestamp, _hash_fila string")
    filas = deduplicar(df, ["poliza_id"], orden_por_actualizacion()).orderBy("poliza_id").collect()
    assert [(r["poliza_id"], r["_hash_fila"]) for r in filas] == [("POL1", "b"), ("POL2", "d")]


def test_deduplicar_es_deterministico_en_empates(spark):
    df = spark.createDataFrame([
        ("POL1", date(2026, 5, 1), datetime(2026, 8, 31), "zz"),
        ("POL1", date(2026, 5, 1), datetime(2026, 8, 31), "aa"),
    ], "poliza_id string, fecha_actualizacion date, _fecha_ingesta timestamp, _hash_fila string")
    assert deduplicar(df, ["poliza_id"], orden_por_actualizacion()).first()["_hash_fila"] == "aa"


def test_a_decimal_devuelve_nulo_si_no_es_numero(spark):
    df = spark.createDataFrame([(" 1285290.00 ",), ("abc",), (None,)], "prima string")
    assert [r[0] for r in df.select(a_decimal("prima")).collect()] == [Decimal("1285290.00"), None, None]
