from pyspark.sql import SparkSession

from src.common.config import Config
from src.common.control import ahora, corte_publicado, registrar_ejecucion
from src.ingestion.bronze import leer_csv


class FuenteNoDisponible(Exception):
    pass


def revisar_archivo(spark: SparkSession, ruta: str, columnas: list[str]) -> str | None:
    try:
        df = leer_csv(spark, ruta)
        recibidas = [c for c in df.columns if not c.startswith("_")]
        sin_filas = df.limit(1).count() == 0
    except Exception as error:
        texto = str(error)
        if any(marca in texto for marca in ("PATH_NOT_FOUND", "UC_VOLUME_NOT_FOUND", "does not exist")):
            return "el archivo o el volumen no existe"
        return f"no se pudo leer: {texto[:300]}"
    faltantes = sorted(set(columnas) - set(recibidas))
    if faltantes:
        return f"faltan columnas {faltantes}"
    if sin_filas:
        return "el archivo no tiene filas"
    return None


def verificar_fuentes(spark: SparkSession, cfg: Config, contratos: dict, logger) -> bool:
    inicio = ahora()
    if cfg.modo == "normal" and corte_publicado(spark, cfg):
        logger.info(f"El corte {cfg.fecha_corte} ya está publicado; modo normal, no se reprocesa. "
                    "Use modo=reproceso para volver a correrlo")
        registrar_ejecucion(spark, cfg, "todas", "ingesta", "OMITIDO", inicio,
                            mensaje_error="corte ya publicado")
        return False

    problemas = {}
    for dataset, contrato in contratos.items():
        ruta = f"{cfg.ruta_fuentes}/{contrato['archivo']}"
        problema = revisar_archivo(spark, ruta, contrato["columnas"])
        if problema:
            problemas[dataset] = f"{ruta}: {problema}"
            logger.error(f"{dataset}: {problemas[dataset]}")
        else:
            logger.info(f"{dataset}: {ruta} disponible")

    if problemas:
        mensaje = "; ".join(f"{d} -> {p}" for d, p in problemas.items())
        registrar_ejecucion(spark, cfg, "todas", "ingesta", "FALLIDO", inicio, mensaje_error=mensaje)
        raise FuenteNoDisponible(f"[{cfg.run_id}] corte {cfg.fecha_corte}: {mensaje}")

    registrar_ejecucion(spark, cfg, "todas", "ingesta", "EXITOSO", inicio)
    logger.info(f"{len(contratos)} fuentes listas para el corte {cfg.fecha_corte} (modo {cfg.modo})")
    return True
