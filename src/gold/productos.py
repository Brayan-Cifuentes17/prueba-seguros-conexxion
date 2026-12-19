from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import Config
from src.common.control import ahora, registrar_ejecucion

DIAS_PROXIMA_A_VENCER = 30


class ReconciliacionFallida(Exception):
    pass


def _corte(cfg: Config):
    return F.lit(cfg.fecha_corte.isoformat()).cast("date")


def _silver(spark: SparkSession, cfg: Config, dataset: str) -> DataFrame:
    return spark.table(cfg.tabla(f"silver_{dataset}")).filter(F.col("_fecha_corte") == _corte(cfg))


def _tiene_regla(regla_id: str):
    return F.exists("_reglas_fallidas", lambda x: x["id"] == regla_id)


def _escribir(df: DataFrame, tabla: str, cfg: Config) -> None:
    (df.withColumn("_fecha_corte", _corte(cfg))
       .withColumn("_run_id", F.lit(cfg.run_id))
       .write.format("delta").mode("overwrite")
       .option("replaceWhere", f"_fecha_corte = '{cfg.fecha_corte.isoformat()}'")
       .option("mergeSchema", "true")
       .saveAsTable(tabla))


# gold_poliza_360
def poliza_360(spark: SparkSession, cfg: Config) -> DataFrame:
    """Una fila por poliza, con datos de cliente, producto, prima, pagos y siniestros."""
    corte = _corte(cfg)
    polizas = _silver(spark, cfg, "polizas")
    clientes = _silver(spark, cfg, "clientes").select(
        "cliente_id", F.col("segmento").alias("segmento_cliente"), F.col("ciudad").alias("ciudad_cliente"))

    recaudos = (_silver(spark, cfg, "recaudos").filter(F.col("fecha_pago") <= corte)
                .groupBy("poliza_id")
                .agg(F.sum(F.when(F.col("estado_transaccion") == "Aplicado", F.col("valor")).otherwise(0))
                      .alias("prima_recaudada"),
                     F.count(F.when(F.col("estado_transaccion") == "Aplicado", 1)).alias("pagos_aplicados"),
                     F.count(F.when(F.col("estado_transaccion") != "Aplicado", 1)).alias("pagos_no_aplicados"),
                     F.max("fecha_pago").alias("ultimo_pago")))

    siniestros = (_silver(spark, cfg, "siniestros").filter(F.col("fecha_ocurrencia") <= corte)
                  .withColumn("_fuera", _tiene_regla("V1"))
                  .withColumn("_costo", F.col("valor_pagado") + F.col("valor_reserva"))
                  .groupBy("poliza_id")
                  .agg(F.count(F.when(~F.col("_fuera"), 1)).alias("siniestros_en_vigencia"),
                       F.sum(F.when(~F.col("_fuera"), F.col("_costo")).otherwise(0)).alias("costo_incurrido"),
                       F.count(F.when(F.col("_fuera"), 1)).alias("siniestros_fuera_vigencia"),
                       F.sum(F.when(F.col("_fuera"), F.col("_costo")).otherwise(0)).alias("costo_fuera_vigencia"),
                       F.max("fecha_ocurrencia").alias("ultimo_siniestro")))

    actividad = (_silver(spark, cfg, "movimientos")
                 .filter((F.col("entidad") == "POLIZA") & (F.col("fecha_evento") <= corte))
                 .groupBy(F.col("id_entidad").alias("poliza_id"))
                 .agg(F.max("fecha_evento").alias("ultimo_evento"),
                      F.max_by("tipo_evento", "fecha_evento").alias("ultimo_tipo_evento")))

    dias_para_vencer = F.datediff("fecha_fin_vigencia", corte)
    return (polizas
            .join(clientes, "cliente_id", "left")
            .join(recaudos, "poliza_id", "left")
            .join(siniestros, "poliza_id", "left")
            .join(actividad, "poliza_id", "left")
            .select(
                "poliza_id", "cliente_id", "cliente_valido",
                F.coalesce("segmento_cliente", F.lit("No identificado")).alias("segmento_cliente"),
                F.coalesce("ciudad_cliente", F.lit("No identificado")).alias("ciudad_cliente"),
                "producto", "sucursal", "canal",
                "fecha_inicio_vigencia", "fecha_fin_vigencia", "estado_reportado", "estado_en_corte",
                F.when(F.col("estado_en_corte") == "Vigente", dias_para_vencer).alias("dias_para_vencer"),
                ((F.col("estado_en_corte") == "Vigente")
                 & (dias_para_vencer <= DIAS_PROXIMA_A_VENCER)).alias("proxima_a_vencer"),
                F.col("prima").alias("prima_emitida"),
                F.coalesce("prima_recaudada", F.lit(0)).cast("decimal(18,2)").alias("prima_recaudada"),
                (F.col("prima") - F.coalesce("prima_recaudada", F.lit(0))).cast("decimal(18,2)")
                  .alias("prima_pendiente"),
                F.coalesce("pagos_aplicados", F.lit(0)).alias("pagos_aplicados"),
                F.coalesce("pagos_no_aplicados", F.lit(0)).alias("pagos_no_aplicados"),
                F.coalesce("siniestros_en_vigencia", F.lit(0)).alias("siniestros_en_vigencia"),
                F.coalesce("costo_incurrido", F.lit(0)).cast("decimal(18,2)").alias("costo_incurrido"),
                F.coalesce("siniestros_fuera_vigencia", F.lit(0)).alias("siniestros_fuera_vigencia"),
                F.coalesce("costo_fuera_vigencia", F.lit(0)).cast("decimal(18,2)").alias("costo_fuera_vigencia"),
                F.greatest("ultimo_evento", "ultimo_pago", "ultimo_siniestro").alias("ultima_actividad"),
                "ultimo_tipo_evento"))


# gold_siniestralidad_mensual
def siniestralidad_mensual(spark: SparkSession, cfg: Config) -> DataFrame:
    """Una fila por mes x producto x sucursal, con exposición, prima devengada y costo incurrido.

    Prima devengada del mes = prima x días de vigencia dentro del mes / días totales de vigencia (S6).
    Los siniestros se asignan al mes de ocurrencia. Solo el costo dentro de vigencia entra en la razón.
    """
    corte = _corte(cfg)
    polizas = _silver(spark, cfg, "polizas").select(
        "poliza_id", "producto", "sucursal", "prima", "fecha_inicio_vigencia", "fecha_fin_vigencia")

    fin_efectivo = F.least("fecha_fin_vigencia", corte)
    meses = (polizas.filter(F.col("fecha_inicio_vigencia") <= corte)
             .withColumn("mes", F.explode(F.sequence(F.trunc("fecha_inicio_vigencia", "month"),
                                                     F.trunc(fin_efectivo, "month"),
                                                     F.expr("interval 1 month"))))
             .withColumn("desde", F.greatest("fecha_inicio_vigencia", "mes"))
             .withColumn("hasta", F.least(fin_efectivo, F.last_day("mes")))
             .withColumn("dias_en_mes", F.datediff("hasta", "desde") + 1)
             .withColumn("dias_vigencia", F.datediff("fecha_fin_vigencia", "fecha_inicio_vigencia") + 1)
             .filter(F.col("dias_en_mes") > 0))

    exposicion = (meses.groupBy("mes", "producto", "sucursal")
                  .agg(F.countDistinct("poliza_id").alias("polizas_expuestas"),
                       F.sum(F.col("prima") * F.col("dias_en_mes") / F.col("dias_vigencia"))
                        .cast("decimal(18,2)").alias("prima_devengada")))

    siniestros = (_silver(spark, cfg, "siniestros").filter(F.col("fecha_ocurrencia") <= corte)
                  .join(polizas.select("poliza_id", "producto", "sucursal"), "poliza_id")
                  .withColumn("mes", F.trunc("fecha_ocurrencia", "month"))
                  .withColumn("_fuera", _tiene_regla("V1"))
                  .withColumn("_costo", F.col("valor_pagado") + F.col("valor_reserva"))
                  .groupBy("mes", "producto", "sucursal")
                  .agg(F.count(F.when(~F.col("_fuera"), 1)).alias("siniestros"),
                       F.sum(F.when(~F.col("_fuera"), F.col("_costo")).otherwise(0))
                        .cast("decimal(18,2)").alias("costo_incurrido"),
                       F.count(F.when(F.col("_fuera"), 1)).alias("siniestros_fuera_vigencia"),
                       F.sum(F.when(F.col("_fuera"), F.col("_costo")).otherwise(0))
                        .cast("decimal(18,2)").alias("costo_fuera_vigencia")))

    return (exposicion.join(siniestros, ["mes", "producto", "sucursal"], "full")
            .select(
                "mes", "producto", "sucursal",
                F.coalesce("polizas_expuestas", F.lit(0)).alias("polizas_expuestas"),
                F.coalesce("prima_devengada", F.lit(0)).cast("decimal(18,2)").alias("prima_devengada"),
                F.coalesce("siniestros", F.lit(0)).alias("siniestros"),
                F.coalesce("costo_incurrido", F.lit(0)).cast("decimal(18,2)").alias("costo_incurrido"),
                F.coalesce("siniestros_fuera_vigencia", F.lit(0)).alias("siniestros_fuera_vigencia"),
                F.coalesce("costo_fuera_vigencia", F.lit(0)).cast("decimal(18,2)").alias("costo_fuera_vigencia"))
            .withColumn("razon_siniestralidad",
                        F.when(F.col("prima_devengada") > 0,
                               F.round(F.col("costo_incurrido") / F.col("prima_devengada"), 4))))


# gold_calidad_pipeline
def calidad_pipeline(spark: SparkSession, cfg: Config) -> DataFrame:
    """Una fila por dataset x regla x ejecución, con el resultado frente al umbral."""
    return (spark.table(cfg.tabla("calidad_resultados"))
            .filter(F.col("fecha_corte") == _corte(cfg))
            .withColumn("umbral", F.lit(cfg.umbral_rechazo))
            .withColumn("resultado",
                        F.when(F.col("fallidos") == 0, "OK")
                         .when(F.col("severidad") == "BLOQUEO", "REGISTROS_EN_CUARENTENA")
                         .when(F.col("severidad") == "ADVERTENCIA", "ADVERTENCIA")
                         .otherwise("INFORMATIVA")))


# reconciliacion
def reconciliar(spark: SparkSession, cfg: Config, contratos: dict) -> DataFrame:
    corte = _corte(cfg)
    cuarentena = spark.table(cfg.tabla("cuarentena")).filter(F.col("fecha_corte") == corte)
    montos = {"polizas": "prima", "recaudos": "valor", "siniestros": "valor_pagado"}
    filas = []

    for dataset, contrato in contratos.items():
        clave = contrato["clave"]
        bronze = spark.table(cfg.tabla(f"bronze_{dataset}")).filter(F.col("_fecha_corte") == corte)
        silver = _silver(spark, cfg, dataset)
        q = cuarentena.filter(F.col("dataset") == dataset).select("clave", "registro").dropDuplicates(["clave"])

        claves_bronze = bronze.select(clave).distinct().count()
        en_silver = silver.select(clave).distinct().count()
        en_cuarentena = q.count()
        filas.append((dataset, "claves: bronze = silver + cuarentena",
                      float(claves_bronze), float(en_silver + en_cuarentena)))

        if dataset in montos:
            col = montos[dataset]
            total_bronze = (bronze.dropDuplicates([clave])
                            .agg(F.sum(F.expr(f"try_cast(trim({col}) as decimal(18,2))"))).first()[0] or 0)
            total_silver = silver.agg(F.sum(col)).first()[0] or 0
            total_q = (q.agg(F.sum(F.get_json_object("registro", f"$.{col}").cast("decimal(18,2)")))
                       .first()[0] or 0)
            filas.append((dataset, f"monto {col}: bronze = silver + cuarentena",
                          float(total_bronze), float(total_silver + total_q)))

    gold = spark.table(cfg.tabla("gold_poliza_360")).filter(F.col("_fecha_corte") == corte)
    pol = _silver(spark, cfg, "polizas")
    filas.append(("gold_poliza_360", "filas: gold = silver_polizas", float(pol.count()), float(gold.count())))
    filas.append(("gold_poliza_360", "prima: gold = silver_polizas",
                  float(pol.agg(F.sum("prima")).first()[0]), float(gold.agg(F.sum("prima_emitida")).first()[0])))

    return (spark.createDataFrame(filas, "dataset string, control string, origen double, destino double")
            .withColumn("diferencia", F.round(F.col("origen") - F.col("destino"), 2))
            .withColumn("cuadra", F.abs(F.col("diferencia")) < 0.01)
            .withColumn("run_id", F.lit(cfg.run_id))
            .withColumn("fecha_corte", corte))


# orquestacion
def construir_gold(spark: SparkSession, cfg: Config, contratos: dict, logger) -> list[dict]:
    productos = {
        "gold_poliza_360": poliza_360,
        "gold_siniestralidad_mensual": siniestralidad_mensual,
        "gold_calidad_pipeline": calidad_pipeline,
    }
    resumen = []
    for nombre, construir in productos.items():
        inicio = ahora()
        try:
            df = construir(spark, cfg)
            _escribir(df, cfg.tabla(nombre), cfg)
            filas = spark.table(cfg.tabla(nombre)).filter(F.col("_fecha_corte") == _corte(cfg)).count()
        except Exception as error:
            logger.error(f"{nombre}: falló la construcción: {error}")
            registrar_ejecucion(spark, cfg, nombre, "gold", "FALLIDO", inicio, mensaje_error=str(error))
            raise
        registrar_ejecucion(spark, cfg, nombre, "gold", "EXITOSO", inicio, filas_escritas=filas)
        logger.info(f"{nombre}: {filas} filas")
        resumen.append({"producto": nombre, "filas": filas})
    return resumen


def validar_reconciliacion(spark: SparkSession, cfg: Config, contratos: dict, logger) -> DataFrame:
    inicio = ahora()
    resultado = reconciliar(spark, cfg, contratos)
    (resultado.write.format("delta").mode("overwrite")
        .option("replaceWhere", f"fecha_corte = '{cfg.fecha_corte.isoformat()}'")
        .saveAsTable(cfg.tabla("reconciliacion")))
    fallidos = resultado.filter(~F.col("cuadra")).count()
    if fallidos:
        mensaje = f"{fallidos} controles de reconciliación no cuadran; revisar la tabla reconciliacion"
        logger.error(mensaje)
        registrar_ejecucion(spark, cfg, "reconciliacion", "validacion", "FALLIDO", inicio, mensaje_error=mensaje)
        raise ReconciliacionFallida(f"[{cfg.run_id}] {mensaje}")
    registrar_ejecucion(spark, cfg, "reconciliacion", "validacion", "EXITOSO", inicio)
    logger.info("Reconciliación: todos los controles cuadran")
    return resultado
