import json
import os
import uuid
from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class Config:
    ambiente: str          # dev, qa o prod
    catalogo: str          # catalogo de Unity Catalog
    esquema: str           # esquema donde quedan las tablas
    ruta_fuentes: str      # carpeta (volumen) con los archivos de entrada
    fecha_corte: date      
    run_id: str            # identificador unico de la ejecucion
    umbral_rechazo: float = 0.05

    def tabla(self, nombre: str) -> str:
        return f"{self.catalogo}.{self.esquema}.{nombre}"


def nuevo_run_id(fecha_corte: date) -> str:
    """Genera un id unico"""
    return f"{fecha_corte:%Y%m%d}-{uuid.uuid4().hex[:8]}"


def cargar_contratos(ruta: str | None = None) -> dict:
    if ruta is None:
        ruta = os.path.join(os.path.dirname(__file__), "..", "..", "resources", "contratos.json")
    with open(os.path.abspath(ruta), encoding="utf-8") as archivo:
        return json.load(archivo)
