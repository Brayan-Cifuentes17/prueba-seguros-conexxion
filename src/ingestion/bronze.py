"""Ingesta Bronze: copia fiel de los archivos, como texto, más columnas de metadatos (prefijo _)."""
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import Config
from src.common.control import actualizar_checkpoint, ahora, registrar_ejecucion


class ContratoInvalido(Exception):
    pass


def leer_csv(spark: SparkSession, ruta: str, separador: str = ";") -> DataFrame:
    return (spark.read
            .option("header", True)
            .option("sep", separador)
            .option("quote", '"')
            .option("escape", '"')
            .option("inferSchema", False)
            .option("encoding", "UTF-8")
            .csv(ruta)
            .select("*", F.col("_metadata.file_path").alias("_archivo_origen")))


def validar_contrato(df: DataFrame, esperadas: list[str], dataset: str, logger) -> None:
    recibidas = [c for c in df.columns if not c.startswith("_")]
    faltantes = sorted(set(esperadas) - set(recibidas))
    sobrantes = sorted(set(recibidas) - set(esperadas))
    if faltantes:
        raise ContratoInvalido(
            f"{dataset}: faltan columnas {faltantes}. Recibidas: {recibidas}")
    if sobrantes:
        logger.warning(f"{dataset}: columnas nuevas no previstas en el contrato: {sobrantes}")


def agregar_metadatos(df: DataFrame, run_id: str, fecha_corte: date) -> DataFrame:
    negocio = [c for c in df.columns if not c.startswith("_")]
    hash_fila = F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("<nulo>")) for c in negocio]), 256)
    return (df
            .withColumn("_fecha_ingesta", F.current_timestamp())
            .withColumn("_run_id", F.lit(run_id))
            .withColumn("_fecha_corte", F.lit(fecha_corte.isoformat()).cast("date"))
            .withColumn("_hash_fila", hash_fila))


def escribir_bronze(df: DataFrame, tabla: str, fecha_corte: date) -> None:
    (df.write
       .format("delta")
       .mode("overwrite")
       .option("replaceWhere", f"_fecha_corte = '{fecha_corte.isoformat()}'")
       .option("mergeSchema", "true")
       .saveAsTable(tabla))


def ingerir_dataset(spark: SparkSession, cfg: Config, dataset: str, contrato: dict, logger) -> dict:
    ruta = f"{cfg.ruta_fuentes}/{contrato['archivo']}"
    tabla = cfg.tabla(f"bronze_{dataset}")
    inicio = ahora()
    logger.info(f"{dataset}: leyendo {ruta}")
    try:
        if contrato.get("tipo_carga", "full") != "full":
            raise NotImplementedError(
                f"{dataset}: tipo de carga '{contrato['tipo_carga']}' no implementado; "
                "solo se soporta full por fecha de corte")
        df = leer_csv(spark, ruta)
        validar_contrato(df, contrato["columnas"], dataset, logger)
        df = agregar_metadatos(df, cfg.run_id, cfg.fecha_corte)
        filas = df.count()
        escribir_bronze(df, tabla, cfg.fecha_corte)
    except Exception as error:
        logger.error(f"{dataset}: falló la ingesta desde {ruta}: {error}")
        registrar_ejecucion(spark, cfg, dataset, "bronze", "FALLIDO", inicio, mensaje_error=str(error))
        raise
    registrar_ejecucion(spark, cfg, dataset, "bronze", "EXITOSO", inicio,
                        filas_leidas=filas, filas_escritas=filas)
    actualizar_checkpoint(spark, cfg, dataset, contrato)
    logger.info(f"{dataset}: {filas} filas escritas en {tabla} (corte {cfg.fecha_corte})")
    return {"dataset": dataset, "tabla": tabla, "filas": filas}
