from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.common.config import Config

ESQUEMA_EJECUCIONES = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("dataset", T.StringType()),
    T.StructField("capa", T.StringType()),
    T.StructField("fecha_corte", T.DateType()),
    T.StructField("estado", T.StringType()),
    T.StructField("inicio", T.TimestampType()),
    T.StructField("fin", T.TimestampType()),
    T.StructField("duracion_seg", T.DoubleType()),
    T.StructField("filas_leidas", T.LongType()),
    T.StructField("filas_escritas", T.LongType()),
    T.StructField("filas_rechazadas", T.LongType()),
    T.StructField("mensaje_error", T.StringType()),
])

ESQUEMA_INGESTAS = T.StructType([
    T.StructField("dataset", T.StringType()),
    T.StructField("archivo", T.StringType()),
    T.StructField("tipo_carga", T.StringType()),
    T.StructField("activo", T.BooleanType()),
    T.StructField("ultimo_corte_exitoso", T.DateType()),
    T.StructField("ultimo_run_id", T.StringType()),
    T.StructField("actualizado_en", T.TimestampType()),
])


def ahora() -> datetime:
    return datetime.now(timezone.utc)


def registrar_ejecucion(spark: SparkSession, cfg: Config, dataset: str, capa: str, estado: str,
                        inicio: datetime, filas_leidas: int = 0, filas_escritas: int = 0,
                        filas_rechazadas: int = 0, mensaje_error: str | None = None) -> None:
    fin = ahora()
    fila = (cfg.run_id, dataset, capa, cfg.fecha_corte, estado, inicio, fin,
            (fin - inicio).total_seconds(), filas_leidas, filas_escritas, filas_rechazadas,
            (mensaje_error or "")[:1000] or None)
    (spark.createDataFrame([fila], ESQUEMA_EJECUCIONES)
          .write.format("delta").mode("append").saveAsTable(cfg.tabla("ctl_ejecuciones")))


def actualizar_checkpoint(spark: SparkSession, cfg: Config, dataset: str, contrato: dict) -> None:
    tabla = cfg.tabla("ctl_ingestas")
    nueva = spark.createDataFrame(
        [(dataset, contrato["archivo"], contrato.get("tipo_carga", "full"), contrato.get("activo", True),
          cfg.fecha_corte, cfg.run_id, ahora())],
        ESQUEMA_INGESTAS)
    if not spark.catalog.tableExists(tabla):
        nueva.write.format("delta").saveAsTable(tabla)
        return
    (DeltaTable.forName(spark, tabla).alias("t")
        .merge(nueva.alias("n"), "t.dataset = n.dataset")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())


def corte_publicado(spark: SparkSession, cfg: Config) -> bool:
    tabla = cfg.tabla("ctl_ejecuciones")
    if not spark.catalog.tableExists(tabla):
        return False
    return (spark.table(tabla)
            .filter((F.col("capa") == "publicacion") & (F.col("estado") == "EXITOSO")
                    & (F.col("fecha_corte") == F.lit(cfg.fecha_corte)))
            .limit(1).count() > 0)
