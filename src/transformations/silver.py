from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

from src.common.config import Config
from src.common.control import ahora, registrar_ejecucion
from src.quality.reglas import (ADVERTENCIA, BLOQUEO, INFORMATIVA, Regla, escribir_por_corte, evaluar,
                                metricas, registros_cuarentena, verificar_umbral)
from src.transformations.comunes import (a_decimal, deduplicar, fechas_no_convertidas,
                                         orden_por_actualizacion, texto_o_no_informado, vacio_a_nulo)
from src.transformations.fechas import es_centinela, parsear_fecha

META = ["_archivo_origen", "_fecha_ingesta", "_fecha_corte", "_hash_fila"]

# Estados que puede tomar cada entidad en el payload de movimientos.
ESTADOS_VALIDOS = {
    "POLIZA": ["Vigente", "Cancelado"],
    "SINIESTRO": ["Cerrado", "Cancelado"],
    "RECAUDO": ["Aplicado", "Cancelado"],
    "CLIENTE": ["Vigente", "Cerrado"],
}


def leer_bronze(spark: SparkSession, cfg: Config, dataset: str) -> DataFrame:
    return (spark.table(cfg.tabla(f"bronze_{dataset}"))
                 .filter(F.col("_fecha_corte") == F.lit(cfg.fecha_corte.isoformat()).cast("date")))


#clientes
def preparar_clientes(spark: SparkSession, cfg: Config):
    fechas = ["fecha_nacimiento", "fecha_actualizacion"]
    df = leer_bronze(spark, cfg, "clientes")
    df = df.withColumn("_fechas_invalidas", fechas_no_convertidas(fechas))
    df = df.select(
        F.trim("cliente_id").alias("cliente_id"),
        vacio_a_nulo("tipo_documento").alias("tipo_documento"),
        vacio_a_nulo("numero_documento").alias("numero_documento"),
        parsear_fecha(F.col("fecha_nacimiento")).alias("fecha_nacimiento"),
        vacio_a_nulo("ciudad").alias("ciudad"),
        vacio_a_nulo("segmento").alias("segmento"),
        vacio_a_nulo("correo").alias("correo"),
        vacio_a_nulo("telefono").alias("telefono"),
        parsear_fecha(F.col("fecha_actualizacion")).alias("fecha_actualizacion"),
        vacio_a_nulo("origen").alias("origen"),
        "_fechas_invalidas", *META)
    df = deduplicar(df, ["cliente_id"], orden_por_actualizacion())

    atributos = ["tipo_documento", "numero_documento", "fecha_nacimiento", "ciudad",
                 "segmento", "correo", "telefono"]
    copia = Window.partitionBy(*atributos).orderBy("cliente_id")
    mismo_doc = Window.partitionBy("numero_documento")
    df = (df.withColumn("_orden_copia", F.row_number().over(copia))
            .withColumn("_clientes_mismo_doc", F.count(F.lit(1)).over(mismo_doc)))

    reglas = [
        Regla("D4", "cliente_copia_con_otro_id", "unicidad", BLOQUEO,
              F.col("numero_documento").isNotNull() & (F.col("_orden_copia") > 1)),
        Regla("D5", "documento_compartido", "consistencia", ADVERTENCIA,
              F.col("numero_documento").isNotNull() & (F.col("_clientes_mismo_doc") > 1)
              & (F.col("_orden_copia") == 1)),
        Regla("D6", "cliente_sin_documento", "completitud", ADVERTENCIA,
              F.col("numero_documento").isNull()),
        Regla("D7", "clientes_fecha_no_convertible", "validez", ADVERTENCIA, F.col("_fechas_invalidas") > 0),
    ]
    return df, reglas, "cliente_id"


#polizas
def preparar_polizas(spark: SparkSession, cfg: Config):
    corte = F.lit(cfg.fecha_corte.isoformat()).cast("date")
    fechas = ["fecha_inicio_vigencia", "fecha_fin_vigencia", "fecha_actualizacion"]
    df = leer_bronze(spark, cfg, "polizas")
    df = df.withColumn("_fechas_invalidas", fechas_no_convertidas(fechas))
    df = df.select(
        F.trim("poliza_id").alias("poliza_id"),
        F.trim("cliente_id").alias("cliente_id"),
        texto_o_no_informado("producto").alias("producto"),
        texto_o_no_informado("sucursal").alias("sucursal"),
        parsear_fecha(F.col("fecha_inicio_vigencia")).alias("fecha_inicio_vigencia"),
        parsear_fecha(F.col("fecha_fin_vigencia")).alias("fecha_fin_vigencia"),
        vacio_a_nulo("estado").alias("estado_reportado"),
        a_decimal("prima").alias("prima"),
        vacio_a_nulo("moneda").alias("moneda"),
        vacio_a_nulo("canal").alias("canal"),
        parsear_fecha(F.col("fecha_actualizacion")).alias("fecha_actualizacion"),
        vacio_a_nulo("origen").alias("origen"),
        (F.trim("producto").isNull() | (F.trim("producto") == "")).alias("_sin_producto"),
        "_fechas_invalidas", *META)
    df = deduplicar(df, ["poliza_id"], orden_por_actualizacion())

    copia = Window.partitionBy("cliente_id", "producto", "sucursal", "fecha_inicio_vigencia",
                               "fecha_fin_vigencia", "prima").orderBy("poliza_id")
    clientes = spark.table(cfg.tabla("silver_clientes")) \
                    .filter(F.col("_fecha_corte") == corte).select("cliente_id").distinct() \
                    .withColumn("_cliente_existe", F.lit(True))

    por_fechas = (F.when(F.col("fecha_inicio_vigencia") > corte, "Futura")
                   .when(F.col("fecha_fin_vigencia") >= corte, "Vigente")
                   .otherwise("Vencida"))
    df = (df.withColumn("_orden_copia", F.row_number().over(copia))
            .join(clientes, "cliente_id", "left")
            .withColumn("cliente_valido", F.coalesce("_cliente_existe", F.lit(False)))
            .drop("_cliente_existe")
            .withColumn("estado_por_fechas", por_fechas)
            .withColumn("estado_en_corte",
                        F.when(F.col("estado_reportado").isin("Cancelada", "Renovada"), F.col("estado_reportado"))
                         .otherwise(F.col("estado_por_fechas"))))

    reglas = [
        Regla("D3", "poliza_copia_con_otro_id", "unicidad", BLOQUEO, F.col("_orden_copia") > 1),
        Regla("D8", "prima_invalida_o_negativa", "validez", BLOQUEO,
              F.col("prima").isNull() | (F.col("prima") < 0)),
        Regla("D11", "vigencia_imposible", "validez", BLOQUEO,
              F.col("fecha_inicio_vigencia").isNull() | F.col("fecha_fin_vigencia").isNull()
              | (F.col("fecha_fin_vigencia") < F.col("fecha_inicio_vigencia"))),
        Regla("D12", "poliza_sin_cliente", "integridad_referencial", ADVERTENCIA, ~F.col("cliente_valido")),
        Regla("D14", "poliza_sin_producto", "completitud", ADVERTENCIA, F.col("_sin_producto")),
        Regla("D21", "estado_reportado_distinto_al_calculado", "consistencia", ADVERTENCIA,
              F.col("estado_reportado").isin("Vigente", "Vencida")
              & (F.col("estado_reportado") != F.col("estado_por_fechas"))),
        Regla("S2", "moneda_distinta_a_cop", "consistencia", INFORMATIVA, F.col("moneda") != "COP"),
        Regla("D7", "polizas_fecha_no_convertible", "validez", ADVERTENCIA, F.col("_fechas_invalidas") > 0),
    ]
    return df, reglas, "poliza_id"


def _polizas_validas(spark: SparkSession, cfg: Config) -> DataFrame:
    corte = F.lit(cfg.fecha_corte.isoformat()).cast("date")
    return (spark.table(cfg.tabla("silver_polizas")).filter(F.col("_fecha_corte") == corte)
                 .select("poliza_id", F.col("fecha_inicio_vigencia").alias("_ini"),
                         F.col("fecha_fin_vigencia").alias("_fin"), F.lit(True).alias("_poliza_existe")))


# recaudos
def preparar_recaudos(spark: SparkSession, cfg: Config):
    fechas = ["fecha_pago", "fecha_ingesta"]
    df = leer_bronze(spark, cfg, "recaudos")
    df = df.withColumn("_fechas_invalidas", fechas_no_convertidas(fechas))
    df = df.select(
        F.trim("recaudo_id").alias("recaudo_id"),
        F.trim("poliza_id").alias("poliza_id"),
        parsear_fecha(F.col("fecha_pago")).alias("fecha_pago"),
        a_decimal("valor").alias("valor"),
        vacio_a_nulo("medio_pago").alias("medio_pago"),
        vacio_a_nulo("estado_transaccion").alias("estado_transaccion"),
        vacio_a_nulo("referencia_bancaria").alias("referencia_bancaria"),
        parsear_fecha(F.col("fecha_ingesta")).alias("fecha_ingesta_fuente"),
        vacio_a_nulo("origen").alias("origen"),
        "_fechas_invalidas", *META)
    df = deduplicar(df, ["recaudo_id"], orden_por_actualizacion("fecha_ingesta_fuente"))
    df = df.join(_polizas_validas(spark, cfg).select("poliza_id", "_poliza_existe"), "poliza_id", "left")

    reglas = [
        Regla("D9", "valor_invalido_o_negativo", "validez", BLOQUEO,
              F.col("valor").isNull() | (F.col("valor") < 0)),
        Regla("D13", "recaudo_sin_poliza_valida", "integridad_referencial", BLOQUEO,
              F.col("_poliza_existe").isNull()),
        Regla("D16", "recaudo_sin_fecha_pago", "completitud", BLOQUEO, F.col("fecha_pago").isNull()),
        Regla("D7", "recaudos_fecha_no_convertible", "validez", ADVERTENCIA, F.col("_fechas_invalidas") > 0),
    ]
    return df, reglas, "recaudo_id"


#siniestros
def preparar_siniestros(spark: SparkSession, cfg: Config):
    fechas = ["fecha_ocurrencia", "fecha_aviso", "fecha_actualizacion"]
    df = leer_bronze(spark, cfg, "siniestros")
    df = df.withColumn("_fechas_invalidas", fechas_no_convertidas(fechas))
    aviso = parsear_fecha(F.col("fecha_aviso"))
    df = df.select(
        F.trim("siniestro_id").alias("siniestro_id"),
        F.trim("poliza_id").alias("poliza_id"),
        parsear_fecha(F.col("fecha_ocurrencia")).alias("fecha_ocurrencia"),
        F.when(es_centinela(aviso), F.lit(None).cast("date")).otherwise(aviso).alias("fecha_aviso"),
        es_centinela(aviso).alias("_aviso_centinela"),
        texto_o_no_informado("tipo_siniestro").alias("tipo_siniestro"),
        texto_o_no_informado("estado").alias("estado"),
        (F.trim("estado").isNull() | (F.trim("estado") == "")).alias("_sin_estado"),
        a_decimal("valor_pagado").alias("valor_pagado"),
        a_decimal("valor_reserva").alias("valor_reserva"),
        vacio_a_nulo("ciudad_ocurrencia").alias("ciudad_ocurrencia"),
        parsear_fecha(F.col("fecha_actualizacion")).alias("fecha_actualizacion"),
        vacio_a_nulo("origen").alias("origen"),
        "_fechas_invalidas", *META)
    df = deduplicar(df, ["siniestro_id"], orden_por_actualizacion())
    df = df.join(_polizas_validas(spark, cfg), "poliza_id", "left")

    reglas = [
        Regla("D10", "montos_invalidos_o_negativos", "validez", BLOQUEO,
              F.col("valor_pagado").isNull() | F.col("valor_reserva").isNull()
              | (F.col("valor_pagado") < 0) | (F.col("valor_reserva") < 0)),
        Regla("D13", "siniestro_sin_poliza_valida", "integridad_referencial", BLOQUEO,
              F.col("_poliza_existe").isNull()),
        Regla("D15", "siniestro_sin_estado", "completitud", ADVERTENCIA, F.col("_sin_estado")),
        Regla("D18", "fecha_aviso_desconocida_o_anterior", "consistencia", ADVERTENCIA,
              F.col("_aviso_centinela") | (F.col("fecha_aviso") < F.col("fecha_ocurrencia"))),
        Regla("V1", "siniestro_fuera_de_vigencia", "consistencia", ADVERTENCIA,
              F.col("_poliza_existe")
              & ((F.col("fecha_ocurrencia") < F.col("_ini")) | (F.col("fecha_ocurrencia") > F.col("_fin")))),
        Regla("D7", "siniestros_fecha_no_convertible", "validez", ADVERTENCIA, F.col("_fechas_invalidas") > 0),
    ]
    return df, reglas, "siniestro_id"


# movimientos
def preparar_movimientos(spark: SparkSession, cfg: Config):
    corte = F.lit(cfg.fecha_corte.isoformat()).cast("date")
    fechas = ["fecha_evento", "fecha_ingesta"]
    payload = "estado_origen string, estado_destino string, usuario_proceso string"
    df = leer_bronze(spark, cfg, "movimientos")
    df = df.withColumn("_fechas_invalidas", fechas_no_convertidas(fechas))
    df = df.select(
        F.trim("evento_id").alias("evento_id"),
        F.upper(F.trim("entidad")).alias("entidad"),
        F.trim("id_entidad").alias("id_entidad"),
        vacio_a_nulo("tipo_evento").alias("tipo_evento"),
        parsear_fecha(F.col("fecha_evento")).alias("fecha_evento"),
        parsear_fecha(F.col("fecha_ingesta")).alias("fecha_ingesta_fuente"),
        F.from_json("payload", payload).alias("_p"),
        F.expr("try_cast(trim(secuencia) as int)").alias("secuencia"),
        vacio_a_nulo("origen").alias("origen"),
        "_fechas_invalidas", *META)
    df = (df.select("*", F.col("_p.estado_origen").alias("estado_origen"),
                    F.col("_p.estado_destino").alias("estado_destino"),
                    F.col("_p.usuario_proceso").alias("usuario_proceso"))
            .drop("_p")
            .withColumn("dias_retraso", F.datediff("fecha_ingesta_fuente", "fecha_evento")))
    df = deduplicar(df, ["evento_id"], orden_por_actualizacion("fecha_ingesta_fuente"))

    ids = None
    for entidad, dataset, clave in [("CLIENTE", "clientes", "cliente_id"), ("POLIZA", "polizas", "poliza_id"),
                                    ("RECAUDO", "recaudos", "recaudo_id"),
                                    ("SINIESTRO", "siniestros", "siniestro_id")]:
        parte = (spark.table(cfg.tabla(f"silver_{dataset}")).filter(F.col("_fecha_corte") == corte)
                      .select(F.lit(entidad).alias("entidad"), F.col(clave).alias("id_entidad")))
        ids = parte if ids is None else ids.unionByName(parte)
    ids = ids.distinct().withColumn("_entidad_existe", F.lit(True))
    df = df.join(ids, ["entidad", "id_entidad"], "left")

    estado_valido = F.lit(False)
    for entidad, estados in ESTADOS_VALIDOS.items():
        estado_valido = estado_valido | ((F.col("entidad") == entidad) & F.col("estado_destino").isin(estados))

    reglas = [
        Regla("D17", "evento_sin_fecha", "completitud", BLOQUEO, F.col("fecha_evento").isNull()),
        Regla("M1", "evento_de_entidad_inexistente", "integridad_referencial", ADVERTENCIA,
              F.col("_entidad_existe").isNull()),
        Regla("D19", "estado_destino_no_valido_para_entidad", "consistencia", INFORMATIVA, ~estado_valido),
        Regla("D20", "evento_tardio_mas_de_30_dias", "oportunidad", INFORMATIVA, F.col("dias_retraso") > 30),
        Regla("D20b", "evento_ingerido_antes_de_ocurrir", "consistencia", ADVERTENCIA, F.col("dias_retraso") < 0),
        Regla("D7", "movimientos_fecha_no_convertible", "validez", ADVERTENCIA, F.col("_fechas_invalidas") > 0),
    ]
    return df, reglas, "evento_id"


PREPARADORES = {
    "clientes": preparar_clientes,
    "polizas": preparar_polizas,
    "recaudos": preparar_recaudos,
    "siniestros": preparar_siniestros,
    "movimientos": preparar_movimientos,
}


def procesar_silver(spark: SparkSession, cfg: Config, dataset: str, logger) -> dict:
    inicio = ahora()
    try:
        df, reglas, clave = PREPARADORES[dataset](spark, cfg)
        filas_leidas = leer_bronze(spark, cfg, dataset).count()
        evaluado = evaluar(df, reglas)


        metricas(evaluado, reglas, dataset, cfg).write.format("delta").mode("append") \
            .option("mergeSchema", "true").saveAsTable(cfg.tabla("calidad_resultados"))
        escribir_por_corte(registros_cuarentena(evaluado, dataset, clave, cfg), cfg.tabla("cuarentena"), dataset, cfg)

        total = evaluado.count()
        rechazados = evaluado.filter("_bloqueado").count()
        verificar_umbral(dataset, total, rechazados, cfg.umbral_rechazo, cfg.run_id, logger)

        tecnicas = [c for c in evaluado.columns
                    if c.startswith("_") and c not in META + ["_reglas_fallidas"]]
        validos = (evaluado.filter(~F.col("_bloqueado"))
                           .drop(*tecnicas)
                           .withColumn("_run_id", F.lit(cfg.run_id)))
        (validos.write.format("delta").mode("overwrite")
                .option("replaceWhere", f"_fecha_corte = '{cfg.fecha_corte.isoformat()}'")
                .option("mergeSchema", "true")
                .saveAsTable(cfg.tabla(f"silver_{dataset}")))
        escritas = total - rechazados
    except Exception as error:
        logger.error(f"{dataset}: falló Silver: {error}")
        registrar_ejecucion(spark, cfg, dataset, "silver", "FALLIDO", inicio, mensaje_error=str(error))
        raise
    registrar_ejecucion(spark, cfg, dataset, "silver", "EXITOSO", inicio, filas_leidas=filas_leidas,
                        filas_escritas=escritas, filas_rechazadas=rechazados)
    logger.info(f"{dataset}: leídas {filas_leidas}, duplicados eliminados {filas_leidas - total}, "
                f"en cuarentena {rechazados}, escritas {escritas}")
    return {"dataset": dataset, "leidas": filas_leidas, "duplicados": filas_leidas - total,
            "cuarentena": rechazados, "escritas": escritas}
