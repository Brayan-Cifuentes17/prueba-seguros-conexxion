from datetime import date

from pyspark.sql import functions as F

from src.transformations.fechas import es_centinela, parsear_fecha


def test_parsear_fecha_unifica_los_tres_formatos(spark):
    df = spark.createDataFrame(
        [("2026-02-09",), ("2026/02/09",), ("04/03/2026",), (" 2026-02-09 ",), ("09-02-2026",), ("",), (None,)],
        "valor string")
    resultado = [r["fecha"] for r in df.select(parsear_fecha(F.col("valor")).alias("fecha")).collect()]
    assert resultado == [date(2026, 2, 9), date(2026, 2, 9), date(2026, 3, 4), date(2026, 2, 9), None, None, None]


def test_parsear_fecha_imposible_no_rompe_en_modo_ansi(spark):
    df = spark.createDataFrame([("31/02/2026",), ("2026-13-01",)], "valor string")
    assert [r[0] for r in df.select(parsear_fecha(F.col("valor"))).collect()] == [None, None]


def test_es_centinela(spark):
    df = spark.createDataFrame([(date(2022, 1, 1),), (date(2026, 1, 1),)], "fecha date")
    assert [r[0] for r in df.select(es_centinela(F.col("fecha"))).collect()] == [True, False]
