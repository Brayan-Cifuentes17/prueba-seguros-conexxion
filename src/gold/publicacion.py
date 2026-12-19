from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import Config
from src.common.control import ahora, registrar_ejecucion

PRODUCTOS = ["gold_poliza_360", "gold_siniestralidad_mensual", "gold_calidad_pipeline"]


class PublicacionBloqueada(Exception):
    pass


def validacion_exitosa(spark: SparkSession, cfg: Config) -> bool:
    if not spark.catalog.tableExists(cfg.tabla("ctl_ejecuciones")):
        return False
    ultima = (spark.table(cfg.tabla("ctl_ejecuciones"))
              .filter((F.col("capa") == "validacion") & (F.col("fecha_corte") == F.lit(cfg.fecha_corte)))
              .orderBy(F.col("fin").desc())
              .select("estado").limit(1).collect())
    return bool(ultima) and ultima[0]["estado"] == "EXITOSO"


def publicar(spark: SparkSession, cfg: Config, logger) -> dict:
    inicio = ahora()
    if not validacion_exitosa(spark, cfg):
        mensaje = f"el corte {cfg.fecha_corte} no tiene una validación exitosa; no se publica"
        logger.error(mensaje)
        registrar_ejecucion(spark, cfg, "gold", "publicacion", "FALLIDO", inicio, mensaje_error=mensaje)
        raise PublicacionBloqueada(f"[{cfg.run_id}] {mensaje}")

    corte = cfg.fecha_corte.isoformat()
    for producto in PRODUCTOS:
        vista = cfg.tabla(producto.replace("gold_", "vw_"))
        spark.sql(f"CREATE OR REPLACE VIEW {vista} AS "
                  f"SELECT * FROM {cfg.tabla(producto)} WHERE _fecha_corte = DATE'{corte}'")
        logger.info(f"{vista} apunta al corte {corte}")

    registrar_ejecucion(spark, cfg, "gold", "publicacion", "EXITOSO", inicio)
    publicado_en = ahora()
    logger.info(f"Corte {corte} publicado; run_id {cfg.run_id}; {publicado_en:%Y-%m-%d %H:%M:%S} UTC")
    return {"fecha_corte": corte, "run_id": cfg.run_id, "publicado_en_utc": publicado_en.isoformat()}
