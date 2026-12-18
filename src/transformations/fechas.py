from pyspark.sql import Column
from pyspark.sql import functions as F

FORMATOS = [
    (r"^\d{4}-\d{2}-\d{2}$", "yyyy-MM-dd"),
    (r"^\d{4}/\d{2}/\d{2}$", "yyyy/MM/dd"),
    (r"^\d{2}/\d{2}/\d{4}$", "dd/MM/yyyy"),
]

# Valor de relleno que usa la fuente 
FECHAS_CENTINELA = ["2022-01-01"]


def parsear_fecha(col: Column) -> Column:
    valor = F.trim(col)
    expr = None
    for patron, formato in FORMATOS:
        convertido = F.to_date(F.try_to_timestamp(valor, F.lit(formato)))
        expr = F.when(valor.rlike(patron), convertido) if expr is None else expr.when(valor.rlike(patron), convertido)
    return expr.otherwise(F.lit(None).cast("date"))


def es_centinela(fecha: Column) -> Column:
    return fecha.isin([F.lit(f).cast("date") for f in FECHAS_CENTINELA])
