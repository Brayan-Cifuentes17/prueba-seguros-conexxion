dbutils.widgets.text("ambiente", "dev")
dbutils.widgets.text("catalogo", "workspace")
dbutils.widgets.text("esquema", "default")
dbutils.widgets.text("ruta_fuentes", "/Volumes/workspace/default/volume1")
dbutils.widgets.text("fecha_corte", "2026-08-31")
dbutils.widgets.text("run_id", "")


import os
import sys

raiz = os.path.abspath("..")
if raiz not in sys.path:
    sys.path.append(raiz)

from datetime import date

from src.common.config import Config, cargar_contratos, nuevo_run_id
from src.common.logging_utils import obtener_logger
from src.ingestion.bronze import ingerir_dataset

fecha_corte = date.fromisoformat(dbutils.widgets.get("fecha_corte"))
run_id = dbutils.widgets.get("run_id") or nuevo_run_id(fecha_corte)

cfg = Config(
    ambiente=dbutils.widgets.get("ambiente"),
    catalogo=dbutils.widgets.get("catalogo"),
    esquema=dbutils.widgets.get("esquema"),
    ruta_fuentes=dbutils.widgets.get("ruta_fuentes"),
    fecha_corte=fecha_corte,
    run_id=run_id,
)
logger = obtener_logger("bronze", cfg.run_id)
logger.info(f"Inicio de ingesta Bronze: {cfg}")


contratos = cargar_contratos()
resultados = [ingerir_dataset(spark, cfg, nombre, contrato, logger)
              for nombre, contrato in contratos.items()]


display(spark.createDataFrame(resultados))
