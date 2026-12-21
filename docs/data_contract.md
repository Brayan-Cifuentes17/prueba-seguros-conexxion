# Contratos de datos


## Reglas comunes a las cinco fuentes

| Tema | Acuerdo |
| --- | --- |
| Formato | CSV , separador `;`, encabezado en la primera fila, comillas dobles para textos con `;` o JSON |
| Ubicación | `/Volumes/workspace/default/volume1/<archivo>` |
| Tipo de carga | `full`: cada archivo trae la foto completa de la fuente a la fecha de corte |
| Frecuencia | Mensual. El Job corre el día 5 a las 6:00 a. m. (hora Colombia) y procesa el mes anterior |
| Fechas | Se aceptan `aaaa-mm-dd`, `aaaa/mm/dd` y `dd/mm/aaaa` (día primero). Cualquier otro formato queda nulo y lo marca la regla D7 |
| Montos | Decimal con punto, en COP. Se guardan como `decimal(18,2)` |
| Columna faltante | La carga falla con `ContratoInvalido` y dice qué columnas faltan |
| Columna nueva | Se acepta, se registra una advertencia en el log y Bronze la agrega (`mergeSchema`). Pasa a Silver solo cuando se actualiza el contrato |
| Archivo vacío o ausente | `00_ingesta` detiene el Job antes de cargar nada y deja el motivo en `ctl_ejecuciones` |
| Desactivar una fuente | `"activo": false` en el contrato; el pipeline deja de leerla sin tocar código |
| Propietario técnico | Ingeniería de datos (`propietario = ingenieria_datos` en las etiquetas de Unity Catalog) |

Lo que el pipeline garantiza hacia adelante: cada fila de Silver tiene llave única por corte, tipos correctos, `_reglas_fallidas` con las advertencias que tuvo, y se puede rastrear hasta su archivo y su ejecución con `_archivo_origen`, `_run_id` y `_hash_fila`. Lo que no cumple una regla de bloqueo no llega a Silver: queda en `cuarentena` con el motivo.

## clientes

| Columna | Tipo en Silver | Obligatoria | Notas |
| --- | --- | --- | --- |
| cliente_id | string | Sí (llave) | |
| tipo_documento | string | No | |
| numero_documento | string | No  | Dato personal, enmascarado |
| fecha_nacimiento | date | No | Dato personal, enmascarado (solo el año) |
| ciudad | string | No | |
| segmento | string | No | |
| correo | string | No | Dato personal, enmascarado |
| telefono | string | No | Dato personal, enmascarado |
| fecha_actualizacion | date | No | Desempata duplicados |
| origen | string | No | |



## polizas

| Columna | Tipo en Silver | Obligatoria | Notas |
| --- | --- | --- | --- |
| poliza_id | string | Sí (llave) | |
| cliente_id | string | Sí | Si el cliente no existe pasa con `cliente_valido = false` |
| producto | string | No  | |
| sucursal | string | No | |
| fecha_inicio_vigencia | date | Sí | |
| fecha_fin_vigencia | date | Sí | `2022-01-01` se trata como fecha ficticia |
| estado | string | No | En Silver se llama `estado_reportado`; se agrega `estado_en_corte` |
| prima | decimal(18,2) | Sí, mayor que 0 | D8 bloquea negativa o ilegible |
| moneda | string | No |  |
| canal | string | No | |
| fecha_actualizacion | date | No | |
| origen | string | No | |


## recaudos

| Columna | Tipo en Silver | Obligatoria | Notas |
| --- | --- | --- | --- |
| recaudo_id | string | Sí (llave) | |
| poliza_id | string | Sí | Debe existir en Silver pólizas  |
| fecha_pago | date | Sí | |
| valor | decimal(18,2) | Sí, mayor que 0 |  |
| medio_pago | string | No | |
| estado_transaccion | string | No | |
| referencia_bancaria | string | No | |
| fecha_ingesta | date | No | En Silver se llama `fecha_ingesta_fuente` |
| origen | string | No | |

## siniestros

| Columna | Tipo en Silver | Obligatoria | Notas |
| --- | --- | --- | --- |
| siniestro_id | string | Sí (llave) | |
| poliza_id | string | Sí | Debe existir en Silver pólizas |
| fecha_ocurrencia | date | Sí | Define el mes en la siniestralidad |
| fecha_aviso | date | No | |
| tipo_siniestro | string | No | |
| estado | string | No (D15 advierte) | |
| valor_pagado | decimal(18,2) | Sí, no negativo |  |
| valor_reserva | decimal(18,2) | Sí, no negativo |  |
| ciudad_ocurrencia | string | No | |
| fecha_actualizacion | date | No | |
| origen | string | No | |


## movimientos

| Columna | Tipo en Silver | Obligatoria | Notas |
| --- | --- | --- | --- |
| evento_id | string | Sí (llave) | |
| entidad | string | Sí | POLIZA, SINIESTRO, RECAUDO o CLIENTE |
| id_entidad | string | Sí | M1 advierte si no existe en Silver |
| tipo_evento | string | No | |
| fecha_evento | date | Sí |  |
| fecha_ingesta | date | No | En Silver se llama `fecha_ingesta_fuente`; con ella se calcula `dias_retraso` |
| payload | JSON en texto | No | Se abre en `estado_origen`, `estado_destino` y `usuario_proceso` |
| secuencia | int | No | |
| origen | string | No | |


## Cómo cambia un contrato
1. El cambio se acuerda con el dueño de la fuente y se hace en `resources/contratos.json` en una rama.
2. Si agrega una columna, primero llega como advertencia en Bronze. Cuando se agrega al contrato, Silver la empieza a tipar y a validar.
3. Si quita o renombra una columna, el contrato se versiona y se avisa antes: con el contrato viejo la carga falla de forma controlada.
4. El PR corre los tests (uno de ellos valida que cada contrato tenga su llave dentro de las columnas).
