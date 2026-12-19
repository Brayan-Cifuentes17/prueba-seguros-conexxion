import json
import os
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

ZONA_NEGOCIO = ZoneInfo("America/Bogota")
MODOS = ("normal", "reproceso")


@dataclass(frozen=True)
class Config:
    ambiente: str
    catalogo: str
    esquema: str
    ruta_fuentes: str
    fecha_corte: date
    run_id: str
    modo: str = "normal"
    umbral_rechazo: float = 0.05

    def tabla(self, nombre: str) -> str:
        return f"{self.catalogo}.{self.esquema}.{nombre}"


def nuevo_run_id(fecha_corte: date) -> str:
    return f"{fecha_corte:%Y%m%d}-{uuid.uuid4().hex[:8]}"


def corte_por_defecto(hoy: date | None = None) -> date:
  
    hoy = hoy or datetime.now(ZONA_NEGOCIO).date()
    return hoy.replace(day=1) - timedelta(days=1)


def construir_config(ambiente: str, catalogo: str, esquema: str, ruta_fuentes: str,
                     fecha_corte: str, run_id: str, modo: str) -> Config:
    modo = (modo or "normal").strip().lower()
    if modo not in MODOS:
        raise ValueError(f"modo '{modo}' no válido; use uno de {MODOS}")
    try:
        corte = date.fromisoformat(fecha_corte.strip()) if fecha_corte and fecha_corte.strip() \
            else corte_por_defecto()
    except ValueError as error:
        raise ValueError(f"fecha_corte '{fecha_corte}' no tiene formato aaaa-mm-dd") from error
    return Config(ambiente, catalogo, esquema, ruta_fuentes.rstrip("/"), corte,
                  run_id.strip() if run_id and run_id.strip() else nuevo_run_id(corte), modo)


PARAMETROS = {
    "ambiente": "dev",
    "catalogo": "workspace",
    "esquema": "default",
    "ruta_fuentes": "/Volumes/workspace/default/volume1",
    "fecha_corte": "",
    "run_id": "",
    "modo": "normal",
}


def config_desde_widgets(dbutils) -> Config:
       for nombre, valor in PARAMETROS.items():
        dbutils.widgets.text(nombre, valor)
    return construir_config(**{nombre: dbutils.widgets.get(nombre) for nombre in PARAMETROS})


def cargar_contratos(ruta: str | None = None, solo_activos: bool = True) -> dict:
    if ruta is None:
        ruta = os.path.join(os.path.dirname(__file__), "..", "..", "resources", "contratos.json")
    with open(os.path.abspath(ruta), encoding="utf-8") as archivo:
        contratos = json.load(archivo)
    if solo_activos:
        contratos = {nombre: c for nombre, c in contratos.items() if c.get("activo", True)}
    return contratos
