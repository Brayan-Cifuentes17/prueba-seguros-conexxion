from datetime import date

import pytest
from pyspark.sql import functions as F

from src.common.config import Config
from src.quality.reglas import (ADVERTENCIA, BLOQUEO, Regla, UmbralCalidadExcedido, evaluar, metricas,
                                registros_cuarentena, verificar_umbral)

CFG = Config("test", "w", "d", "/x", date(2026, 8, 31), "test-run")


def _reglas():
    return [Regla("R1", "prima_negativa", "validez", BLOQUEO, F.col("prima") < 0),
            Regla("R2", "sin_producto", "completitud", ADVERTENCIA, F.col("producto").isNull())]


def _datos(spark):
    return spark.createDataFrame(
        [("P1", 100.0, "Autos", "f1", "h1"), ("P2", -5.0, "Hogar", "f1", "h2"), ("P3", 50.0, None, "f1", "h3"),
         ("P4", None, None, "f1", "h4")],
        "poliza_id string, prima double, producto string, _archivo_origen string, _hash_fila string")


def test_evaluar_bloquea_solo_por_reglas_de_bloqueo(spark):
    filas = {r["poliza_id"]: r for r in evaluar(_datos(spark), _reglas()).collect()}
    assert filas["P1"]["_bloqueado"] is False and filas["P1"]["_reglas_fallidas"] == []
    assert filas["P2"]["_bloqueado"] is True
    assert filas["P3"]["_bloqueado"] is False and filas["P3"]["_reglas_fallidas"][0]["id"] == "R2"
    assert filas["P4"]["_bloqueado"] is False


def test_metricas_cuenta_fallidos_por_regla(spark):
    m = {r["regla_id"]: r for r in metricas(evaluar(_datos(spark), _reglas()), _reglas(), "polizas", CFG).collect()}
    assert (m["R1"]["evaluados"], m["R1"]["fallidos"]) == (4, 1)
    assert m["R2"]["fallidos"] == 2
    assert m["R2"]["porcentaje_falla"] == 0.5


def test_cuarentena_guarda_registro_y_regla(spark):
    q = registros_cuarentena(evaluar(_datos(spark), _reglas()), "polizas", "poliza_id", CFG).collect()
    assert len(q) == 1
    assert (q[0]["clave"], q[0]["regla_id"], q[0]["run_id"]) == ("P2", "R1", "test-run")
    assert '"prima":-5.0' in q[0]["registro"]


def test_umbral_permite_hasta_el_limite(logger):
    assert verificar_umbral("polizas", 100, 5, 0.05, "r", logger) == 0.05


def test_umbral_detiene_si_se_supera(logger):
    with pytest.raises(UmbralCalidadExcedido, match="supera el umbral"):
        verificar_umbral("polizas", 100, 6, 0.05, "r", logger)
