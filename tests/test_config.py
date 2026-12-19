import json
from datetime import date

import pytest

from src.common.config import cargar_contratos, construir_config, corte_por_defecto


@pytest.mark.parametrize("hoy, esperado", [
    (date(2026, 9, 5), date(2026, 8, 31)),
    (date(2027, 1, 5), date(2026, 12, 31)),
    (date(2028, 3, 5), date(2028, 2, 29)),
])
def test_corte_por_defecto_es_fin_del_mes_anterior(hoy, esperado):
    assert corte_por_defecto(hoy) == esperado


def test_config_con_fecha_y_modo_explicitos():
    cfg = construir_config("dev", "workspace", "default", "/Volumes/x/", "2026-08-31", "", "REPROCESO")
    assert cfg.fecha_corte == date(2026, 8, 31)
    assert cfg.modo == "reproceso"
    assert cfg.ruta_fuentes == "/Volumes/x"
    assert cfg.run_id.startswith("20260831-")
    assert cfg.tabla("silver_polizas") == "workspace.default.silver_polizas"


def test_config_respeta_run_id_del_job():
    cfg = construir_config("dev", "w", "d", "/x", "2026-08-31", "289655780334240", "normal")
    assert cfg.run_id == "289655780334240"


@pytest.mark.parametrize("fecha, modo", [("31/08/2026", "normal"), ("2026-08-31", "full")])
def test_config_rechaza_parametros_invalidos(fecha, modo):
    with pytest.raises(ValueError):
        construir_config("dev", "w", "d", "/x", fecha, "", modo)


def test_cargar_contratos_omite_inactivos(tmp_path):
    ruta = tmp_path / "contratos.json"
    ruta.write_text(json.dumps({
        "clientes": {"archivo": "clientes.csv", "clave": "cliente_id", "columnas": [], "activo": True},
        "viejo": {"archivo": "viejo.csv", "clave": "id", "columnas": [], "activo": False},
    }), encoding="utf-8")
    assert list(cargar_contratos(str(ruta))) == ["clientes"]
    assert len(cargar_contratos(str(ruta), solo_activos=False)) == 2


def test_contratos_del_repo_tienen_clave_y_columnas():
    contratos = cargar_contratos()
    assert set(contratos) == {"clientes", "polizas", "recaudos", "siniestros", "movimientos"}
    for nombre, contrato in contratos.items():
        assert contrato["clave"] in contrato["columnas"], nombre
