# Catálogo de reglas de calidad

Las 28 reglas que aplica Silver, con su dimensión de calidad, severidad y resultado en el corte del 31 de agosto de 2026 (ejecución del Job). Están definidas en código en `src/transformations/silver.py` y se evalúan con `src/quality/reglas.py`. El detalle de cada decisión está en `docs/supuestos_y_decisiones.md`.

La deduplicación (D1 y D2) no aparece como regla porque no aparta registros: deja una sola versión por llave con un desempate determinístico.

| Dataset | Id | Regla | Dimensión | Severidad | Fallidos |
| --- | --- | --- | --- | --- | --- |
| clientes | D4 | cliente_copia_con_otro_id | Unicidad | Bloqueo | 1 |
| clientes | D5 | documento_compartido | Consistencia | Advertencia | 11 |
| clientes | D6 | cliente_sin_documento | Completitud | Advertencia | 6 |
| clientes | D7 | clientes_fecha_no_convertible | Validez | Advertencia | 0 |
| polizas | D3 | poliza_copia_con_otro_id | Unicidad | Bloqueo | 1 |
| polizas | D8 | prima_invalida_o_negativa | Validez | Bloqueo | 5 |
| polizas | D11 | vigencia_imposible | Validez | Bloqueo | 5 |
| polizas | D12 | poliza_sin_cliente | Integridad referencial | Advertencia | 8 |
| polizas | D14 | poliza_sin_producto | Completitud | Advertencia | 5 |
| polizas | D21 | estado_reportado_distinto_al_calculado | Consistencia | Advertencia | 1 |
| polizas | S2 | moneda_distinta_a_cop | Consistencia | Informativa | 0 |
| polizas | D7 | polizas_fecha_no_convertible | Validez | Advertencia | 0 |
| recaudos | D9 | valor_invalido_o_negativo | Validez | Bloqueo | 8 |
| recaudos | D13 | recaudo_sin_poliza_valida | Integridad referencial | Bloqueo | 53 |
| recaudos | D16 | recaudo_sin_fecha_pago | Completitud | Bloqueo | 6 |
| recaudos | D7 | recaudos_fecha_no_convertible | Validez | Advertencia | 0 |
| siniestros | D10 | montos_invalidos_o_negativos | Validez | Bloqueo | 6 |
| siniestros | D13 | siniestro_sin_poliza_valida | Integridad referencial | Bloqueo | 30 |
| siniestros | D15 | siniestro_sin_estado | Completitud | Advertencia | 5 |
| siniestros | D18 | fecha_aviso_desconocida_o_anterior | Consistencia | Advertencia | 5 |
| siniestros | V1 | siniestro_fuera_de_vigencia | Consistencia | Advertencia | 1.986 |
| siniestros | D7 | siniestros_fecha_no_convertible | Validez | Advertencia | 0 |
| movimientos | D17 | evento_sin_fecha | Completitud | Bloqueo | 8 |
| movimientos | M1 | evento_de_entidad_inexistente | Integridad referencial | Advertencia | 99 |
| movimientos | D19 | estado_destino_no_valido_para_entidad | Consistencia | Informativa | 4.001 |
| movimientos | D20 | evento_tardio_mas_de_30_dias | Oportunidad | Informativa | 2.470 |
| movimientos | D20b | evento_ingerido_antes_de_ocurrir | Consistencia | Advertencia | 3 |
| movimientos | D7 | movimientos_fecha_no_convertible | Validez | Advertencia | 0 |


