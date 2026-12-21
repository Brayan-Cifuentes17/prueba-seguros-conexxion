from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F


def a_decimal(col_nombre: str, precision: str = "18,2") -> Column:
    return F.expr(f"try_cast(trim({col_nombre}) as decimal({precision}))")


def texto_o_no_informado(col_nombre: str) -> Column:
    limpio = F.trim(F.col(col_nombre))
    return F.when(limpio.isNull() | (limpio == ""), F.lit("No informado")).otherwise(limpio)


def vacio_a_nulo(col_nombre: str) -> Column:
    limpio = F.trim(F.col(col_nombre))
    return F.when(limpio == "", F.lit(None)).otherwise(limpio)


def deduplicar(df: DataFrame, claves: list[str], orden: list[Column]) -> DataFrame:
    ventana = Window.partitionBy(*claves).orderBy(*orden)
    return (df.withColumn("_rn", F.row_number().over(ventana))
              .filter(F.col("_rn") == 1)
              .drop("_rn"))


def orden_por_actualizacion(col_fecha: str = "fecha_actualizacion") -> list[Column]:
    return [F.col(col_fecha).desc_nulls_last(),
            F.col("_fecha_ingesta").desc(),
            F.col("_hash_fila").asc()]


def fechas_no_convertidas(columnas: list[str]) -> Column:
    """Cuenta, por fila, las fechas que traían valor pero no se pudieron convertir."""
    from src.transformations.fechas import parsear_fecha
    total = F.lit(0)
    for c in columnas:
        limpio = F.trim(F.col(c))
        total = total + F.when(limpio.isNotNull() & (limpio != "") & parsear_fecha(F.col(c)).isNull(), 1).otherwise(0)
    return total
