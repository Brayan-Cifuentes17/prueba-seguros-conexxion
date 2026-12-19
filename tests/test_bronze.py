from datetime import date

import pytest

from src.ingestion.bronze import ContratoInvalido, agregar_metadatos, validar_contrato


def test_contrato_falla_si_falta_una_columna(spark, logger):
    df = spark.createDataFrame([("C1",)], "cliente_id string")
    with pytest.raises(ContratoInvalido, match="faltan columnas"):
        validar_contrato(df, ["cliente_id", "segmento"], "clientes", logger)


def test_contrato_acepta_columnas_nuevas(spark, logger):
    df = spark.createDataFrame([("C1", "x", "nueva")], "cliente_id string, segmento string, extra string")
    validar_contrato(df, ["cliente_id", "segmento"], "clientes", logger)


def test_hash_es_igual_para_la_misma_fila(spark):
    df = spark.createDataFrame([("C1", None), ("C1", None), ("C2", "x")], "cliente_id string, segmento string")
    filas = agregar_metadatos(df, "r1", date(2026, 8, 31)).collect()
    assert filas[0]["_hash_fila"] == filas[1]["_hash_fila"] != filas[2]["_hash_fila"]
    assert filas[0]["_fecha_corte"] == date(2026, 8, 31) and filas[0]["_run_id"] == "r1"
