from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import Config

BLOQUEO = "BLOQUEO"
ADVERTENCIA = "ADVERTENCIA"
INFORMATIVA = "INFORMATIVA"


class UmbralCalidadExcedido(Exception):
    pass


@dataclass
class Regla:
    id: str
    nombre: str
    dimension: str
    severidad: str
    falla: Column  


def evaluar(df: DataFrame, reglas: list[Regla]) -> DataFrame:
    fallos = F.array(*[
        F.when(F.coalesce(r.falla, F.lit(False)),
               F.struct(F.lit(r.id).alias("id"), F.lit(r.nombre).alias("nombre"),
                        F.lit(r.severidad).alias("severidad")))
        for r in reglas])
    return (df.withColumn("_reglas_fallidas", F.filter(fallos, lambda x: x.isNotNull()))
              .withColumn("_bloqueado", F.exists("_reglas_fallidas", lambda x: x["severidad"] == BLOQUEO)))


def _coincide_id(regla_id: str):
    return lambda x: x["id"] == regla_id


def metricas(df_evaluado: DataFrame, reglas: list[Regla], dataset: str, cfg: Config) -> DataFrame:
    agregados = [F.count(F.lit(1)).alias("evaluados")] + [
        F.sum(F.when(F.exists("_reglas_fallidas", _coincide_id(r.id)), 1).otherwise(0)).alias(r.id)
        for r in reglas]
    fila = df_evaluado.agg(*agregados).first()
    spark = df_evaluado.sparkSession
    datos = [(cfg.run_id, cfg.fecha_corte, dataset, r.id, r.nombre, r.dimension, r.severidad,
              int(fila["evaluados"]), int(fila[r.id] or 0)) for r in reglas]
    return (spark.createDataFrame(datos, "run_id string, fecha_corte date, dataset string, regla_id string, "
                                         "regla string, dimension string, severidad string, "
                                         "evaluados long, fallidos long")
                 .withColumn("porcentaje_falla", F.round(F.col("fallidos") / F.col("evaluados"), 6)))


def verificar_umbral(dataset: str, total: int, rechazados: int, umbral: float, run_id: str, logger) -> float:
    porcentaje = rechazados / total if total else 0.0
    if porcentaje > umbral:
        mensaje = (f"{dataset}: {rechazados} de {total} filas en cuarentena ({porcentaje:.1%}), "
                   f"supera el umbral de {umbral:.0%}. Se detiene la carga.")
        logger.error(mensaje)
        raise UmbralCalidadExcedido(f"[{run_id}] {mensaje}")
    logger.info(f"{dataset}: rechazo {porcentaje:.2%} dentro del umbral de {umbral:.0%}")
    return porcentaje


def registros_cuarentena(df_evaluado: DataFrame, dataset: str, clave: str, cfg: Config) -> DataFrame:
    negocio = [c for c in df_evaluado.columns if not c.startswith("_")]
    return (df_evaluado.filter("_bloqueado")
            .select(F.lit(dataset).alias("dataset"),
                    F.col(clave).cast("string").alias("clave"),
                    F.explode(F.filter("_reglas_fallidas", lambda x: x["severidad"] == BLOQUEO)).alias("regla"),
                    F.to_json(F.struct(*negocio)).alias("registro"),
                    "_archivo_origen", "_hash_fila")
            .select("dataset", "clave", F.col("regla.id").alias("regla_id"),
                    F.col("regla.nombre").alias("regla"), "registro", "_archivo_origen", "_hash_fila",
                    F.lit(cfg.run_id).alias("run_id"),
                    F.lit(cfg.fecha_corte.isoformat()).cast("date").alias("fecha_corte"),
                    F.current_timestamp().alias("fecha_registro")))


def escribir_por_corte(df: DataFrame, tabla: str, dataset: str, cfg: Config) -> None:
    condicion = f"dataset = '{dataset}' AND fecha_corte = '{cfg.fecha_corte.isoformat()}'"
    (df.write.format("delta").mode("overwrite")
       .option("replaceWhere", condicion).option("mergeSchema", "true")
       .saveAsTable(tabla))
