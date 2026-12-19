from pyspark.sql import SparkSession

from src.common.config import Config

GRUPO_DATOS_SENSIBLES = "datos_sensibles"
PROPIETARIO = "ingenieria_datos"
DATASETS = ["clientes", "polizas", "recaudos", "siniestros", "movimientos"]

TABLAS = {
    **{f"bronze_{d}": ("bronze", f"Copia fiel de {d}.csv como texto, con metadatos de carga. "
                                 "Uso exclusivo del pipeline.") for d in DATASETS},
    **{f"silver_{d}": ("silver", f"{d.capitalize()} tipados, deduplicados y validados. "
                                 "_reglas_fallidas guarda advertencias e informativas.") for d in DATASETS},
    "gold_poliza_360": ("gold", "Una fila por póliza y corte: estado, primas, recaudo, siniestros y última "
                                "actividad. Sin datos personales."),
    "gold_siniestralidad_mensual": ("gold", "Mes x producto x sucursal: pólizas expuestas, prima devengada, "
                                            "costo incurrido y razón de siniestralidad."),
    "gold_calidad_pipeline": ("gold", "Dataset x regla x ejecución: evaluados, fallidos y resultado frente al umbral."),
    "cuarentena": ("calidad", "Registros que incumplen reglas de bloqueo, con la regla, el registro en JSON "
                              "y la ejecución de origen."),
    "calidad_resultados": ("calidad", "Métricas por regla y ejecución que produce Silver."),
    "reconciliacion": ("calidad", "Controles de conteo y montos entre Bronze, Silver, cuarentena y Gold por corte."),
    "ctl_ingestas": ("control", "Configuración por fuente y último corte exitoso."),
    "ctl_ejecuciones": ("control", "Bitácora de cada etapa del pipeline por run_id."),
}
CON_DATOS_PERSONALES = {"bronze_clientes", "silver_clientes", "cuarentena"}
COLUMNAS_PERSONALES = {
    "numero_documento": "fn_mascara_documento",
    "correo": "fn_mascara_correo",
    "telefono": "fn_mascara_telefono",
    "fecha_nacimiento": "fn_mascara_fecha",
}
VISTAS = ["vw_poliza_360", "vw_siniestralidad_mensual", "vw_calidad_pipeline"]
LECTURA = list(TABLAS) + VISTAS
TABLAS_ENMASCARADAS = ["bronze_clientes", "silver_clientes"]


def _existe(spark: SparkSession, tabla: str) -> bool:
    return spark.catalog.tableExists(tabla)


def documentar(spark: SparkSession, cfg: Config, logger) -> None:
    for nombre, (capa, comentario) in TABLAS.items():
        tabla = cfg.tabla(nombre)
        if not _existe(spark, tabla):
            logger.warning(f"{tabla} no existe todavía; se omite")
            continue
        sensibilidad = "alta" if nombre in CON_DATOS_PERSONALES else "interna"
        spark.sql(f"COMMENT ON TABLE {tabla} IS '{comentario}'")
        spark.sql(f"ALTER TABLE {tabla} SET TAGS ('capa' = '{capa}', 'dominio' = 'seguros', "
                  f"'propietario' = '{PROPIETARIO}', 'sensibilidad' = '{sensibilidad}')")
        logger.info(f"{tabla}: comentario y etiquetas aplicados")
    for nombre in ("bronze_clientes", "silver_clientes"):
        for columna in COLUMNAS_PERSONALES:
            spark.sql(f"ALTER TABLE {cfg.tabla(nombre)} ALTER COLUMN {columna} SET TAGS ('pii' = 'true')")
            spark.sql(f"ALTER TABLE {cfg.tabla(nombre)} ALTER COLUMN {columna} "
                      "COMMENT 'Dato personal: se enmascara salvo para el grupo datos_sensibles'")
        logger.info(f"{cfg.tabla(nombre)}: columnas personales etiquetadas")


def crear_funciones_mascara(spark: SparkSession, cfg: Config) -> None:
    miembro = f"is_account_group_member('{GRUPO_DATOS_SENSIBLES}')"
    f = cfg.tabla
    spark.sql(f"""CREATE OR REPLACE FUNCTION {f('fn_mascara_documento')}(valor STRING) RETURNS STRING
        COMMENT 'Deja visibles los últimos 4 caracteres'
        RETURN CASE WHEN {miembro} OR valor IS NULL THEN valor
                    ELSE concat(repeat('*', greatest(length(valor) - 4, 0)), right(valor, 4)) END""")
    spark.sql(f"""CREATE OR REPLACE FUNCTION {f('fn_mascara_correo')}(valor STRING) RETURNS STRING
        COMMENT 'Deja la primera letra y el dominio'
        RETURN CASE WHEN {miembro} OR valor IS NULL THEN valor
                    ELSE concat(left(valor, 1), '***@', substring_index(valor, '@', -1)) END""")
    spark.sql(f"""CREATE OR REPLACE FUNCTION {f('fn_mascara_telefono')}(valor STRING) RETURNS STRING
        COMMENT 'Deja visibles los últimos 3 dígitos'
        RETURN CASE WHEN {miembro} OR valor IS NULL THEN valor
                    ELSE concat('*******', right(valor, 3)) END""")
    spark.sql(f"""CREATE OR REPLACE FUNCTION {f('fn_mascara_fecha')}(valor DATE) RETURNS DATE
        COMMENT 'Deja solo el año de nacimiento (1 de enero)'
        RETURN CASE WHEN {miembro} OR valor IS NULL THEN valor ELSE make_date(year(valor), 1, 1) END""")
    spark.sql(f"""CREATE OR REPLACE FUNCTION {f('fn_mascara_texto')}(valor STRING) RETURNS STRING
        COMMENT 'Oculta por completo un texto; se usa en Bronze, donde las fechas llegan como texto'
        RETURN CASE WHEN {miembro} OR valor IS NULL THEN valor ELSE '****' END""")
    spark.sql(f"""CREATE OR REPLACE FUNCTION {f('fn_mascara_registro')}(registro STRING, dataset STRING)
        RETURNS STRING
        COMMENT 'Oculta el JSON de clientes en cuarentena'
        RETURN CASE WHEN {miembro} OR dataset <> 'clientes' THEN registro
                    ELSE '{{"detalle": "oculto, contiene datos personales"}}' END""")


def enmascarar(spark: SparkSession, cfg: Config, logger) -> None:
    crear_funciones_mascara(spark, cfg)
    for nombre in TABLAS_ENMASCARADAS:
        for columna, funcion in COLUMNAS_PERSONALES.items():
            if nombre.startswith("bronze_") and columna == "fecha_nacimiento":
                funcion = "fn_mascara_texto"
            spark.sql(f"ALTER TABLE {cfg.tabla(nombre)} ALTER COLUMN {columna} SET MASK {cfg.tabla(funcion)}")
        logger.info(f"{cfg.tabla(nombre)}: máscaras aplicadas")
    spark.sql(f"ALTER TABLE {cfg.tabla('cuarentena')} ALTER COLUMN registro "
              f"SET MASK {cfg.tabla('fn_mascara_registro')} USING COLUMNS (dataset)")
    logger.info(f"{cfg.tabla('cuarentena')}.registro: máscara aplicada")


def quitar_mascaras(spark: SparkSession, cfg: Config, logger) -> None:
    for nombre in TABLAS_ENMASCARADAS:
        for columna in COLUMNAS_PERSONALES:
            spark.sql(f"ALTER TABLE {cfg.tabla(nombre)} ALTER COLUMN {columna} DROP MASK")
    spark.sql(f"ALTER TABLE {cfg.tabla('cuarentena')} ALTER COLUMN registro DROP MASK")
    logger.warning("Máscaras retiradas")


def dar_lectura(spark: SparkSession, cfg: Config, usuarios: list[str], logger) -> list[dict]:
    resultado = []
    for usuario in usuarios:
        quien = f"`{usuario}`"
        try:
            spark.sql(f"GRANT USE CATALOG ON CATALOG {cfg.catalogo} TO {quien}")
            spark.sql(f"GRANT USE SCHEMA ON SCHEMA {cfg.catalogo}.{cfg.esquema} TO {quien}")
            try:
                spark.sql(f"GRANT BROWSE ON CATALOG {cfg.catalogo} TO {quien}")
            except Exception as error:
                logger.warning(f"{usuario}: BROWSE no disponible ({str(error).splitlines()[0][:150]})")
            for nombre in LECTURA:
                if _existe(spark, cfg.tabla(nombre)):
                    spark.sql(f"GRANT SELECT ON TABLE {cfg.tabla(nombre)} TO {quien}")
            resultado.append({"usuario": usuario, "estado": "OK", "detalle": f"SELECT en {len(LECTURA)} objetos"})
            logger.info(f"{usuario}: lectura otorgada")
        except Exception as error:
            mensaje = str(error).splitlines()[0][:300]
            resultado.append({"usuario": usuario, "estado": "ERROR", "detalle": mensaje})
            logger.error(f"{usuario}: no se pudo otorgar lectura ({mensaje}). "
                         "Verifique que el usuario esté agregado al workspace")
    return resultado
