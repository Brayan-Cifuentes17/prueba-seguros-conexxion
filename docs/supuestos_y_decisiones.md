# Supuestos y decisiones

Registro de las decisiones tomadas a partir del análisis hecho en `notebooks/perfilamiento_fuentes`

## Severidad de las reglas

- **Bloqueo:** el registro no pasa a Silver y va a la tabla de cuarentena con la regla incumplida, la fecha y el id de la ejecución. El resto del archivo sigue normal.
- **Advertencia:** el registro pasa a Silver marcado y aparece en el reporte de calidad.
- **Informativa:** solo se mide y se reporta.

Umbral por dataset: si más del 5 % de las filas de un archivo va a cuarentena, la ejecución se detiene, porque eso indica un problema en la fuente y no registros sueltos.

## Supuestos generales

| ID | Supuesto | Justificación |
|---|---|---|
| S1 | La fecha de corte es un parámetro. Si llega vacía se usa el último día del mes anterior a la ejecución, en hora de Colombia | El Job del día 5 procesa así el mes anterior sin que nadie escriba la fecha. Para la prueba se usa el 31 de agosto de 2026, la fecha más reciente en los datos. |
| S2 | Moneda única COP | Todas las pólizas traen `moneda = COP`.|
| S3 | Las fechas `dd/mm/aaaa` se interpretan con el día primero | Es el estándar en Colombia. Hay valores que lo confirman, por ejemplo `31/01/1947` y `22/09/1959`, imposibles como mes/día. |
| S4 | Una póliza está próxima a vencer si está vigente y le quedan 30 días o menos en la fecha de corte | Queda como parámetro. |
| S5 | Costo incurrido = valor pagado + valor reserva | Fórmula estándar: lo pagado más lo que se reservó para pagar. |
| S6 | Prima devengada del mes = prima × días de vigencia dentro del mes ÷ días totales de vigencia | Reparto lineal de la prima en el tiempo de cobertura. |
| S7 | En la pregunta de primas por mes, el mes es el de emisión (inicio de vigencia) | Cada póliza queda en un solo mes, y prima emitida, recaudada y pendiente se comparan sobre las mismas pólizas. |
| S8 | Las marcas de tiempo técnicas (`_fecha_ingesta`, `inicio`, `fin`) se guardan en UTC | Es la convención de la plataforma. Las consultas para el negocio las convierten a hora Colombia. |

## Decisiones por hallazgo

| ID | Hallazgo | Decisión | Severidad |
|---|---|---|---|
| D1 | 1 duplicado exacto en cada archivo | Se conserva en Bronze, que debe ser copia fiel. En Silver se elimina. | Informativa |
| D2 | Duplicados por clave (mismo id), que coinciden con los duplicados exactos | Si dos filas tienen el mismo id, se mantiene la de `fecha_actualizacion` más reciente. Si empatan, la de ingesta más reciente, y si siguen empatadas, se decide por el hash de la fila. Así cada ejecución elige siempre el mismo registro. | Informativa |
| D3 | Póliza copiada con otro id (`POL9999998` igual a `POL0000251` en todo lo demás) | Se considera repetida una póliza con el mismo cliente, producto, sucursal, vigencia y prima. Se conserva el id original y la copia va a cuarentena. | Bloqueo |
| D4 | Cliente duplicado con otro id (`CLI999901` igual a `CLI000076`) | La clave de negocio del cliente es tipo y número de documento. Si todo lo demás coincide, se conserva el id original y la copia va a cuarentena. | Bloqueo |
| D5 | Mismo número de documento en clientes con datos distintos o con tipos distintos (NIT en uno, CC o CE en otro) | No se fusionan, porque no hay evidencia suficiente de que sean la misma persona. Pasan a Silver marcados para revisión. | Advertencia |
| D6 |  clientes sin número de documento | Pasan a Silver (el `cliente_id` es válido) marcados como incompletos. | Advertencia |
| D7 | Fechas en tres formatos (`aaaa-mm-dd`, `aaaa/mm/dd`, `dd/mm/aaaa`) | Se identifica el formato con expresiones regulares y se convierte con su patrón a tipo DATE, así que en Silver todas las fechas quedan en un solo tipo. Bronze conserva el texto original para trazabilidad. Una fecha que no se pueda convertir (formato desconocido o fecha imposible, como 30 de febrero) queda nula y se reporta. | Advertencia |
| D8 |  primas negativas | Una prima emitida no puede ser negativa, así que es un error de origen. | Bloqueo |
| D9 |  recaudos negativos, con estado "Aplicado" | No son reversiones, porque esas tienen estado "Reversado". Un pago aplicado con valor negativo es inconsistente. | Bloqueo |
| D10 |  siniestros con valor pagado negativo | Podrían ser recobros, pero ningún campo lo indica, así que se tratan como error. | Bloqueo |
| D11 |  pólizas con fin de vigencia anterior al inicio (todas con fin `2022-01-01`, una fecha de relleno) | Con una vigencia imposible no se puede calcular exposición ni prima devengada. | Bloqueo |
| D12 |  pólizas con clientes inexistentes | Se tratan como dimensión que llega tarde. Pasan a Silver con `cliente_valido = false` y en Gold aparecen con cliente "No identificado". Se conservan su prima, sus recaudos y sus siniestros, para que los indicadores financieros cuadren con la fuente. Se reportan en discrepancias y en `gold_calidad_pipeline`. El id original no se reemplaza, y como la validez se recalcula en cada ejecución, cuando el cliente llegue la siguiente corrida lo asocia sola. | Advertencia |
| D13 | Recaudos  y siniestros  sin póliza válida | No se pueden asignar a producto ni sucursal, así que van a cuarentena. La validación se hace contra la Silver de pólizas, para que una póliza en cuarentena arrastre también sus recaudos y siniestros. | Bloqueo |
| D14 |  pólizas sin producto | Pasan como "No informado", para no perder su prima en los totales. | Advertencia |
| D15 |  siniestros sin estado | Pasan como "No informado". | Advertencia |
| D16 |  recaudos sin fecha de pago | Sin fecha no se pueden asignar a un período. | Bloqueo |
| D17 |  eventos sin fecha | Sin fecha no se pueden ordenar. | Bloqueo |
| D18 |  siniestros con fecha de aviso anterior a la de ocurrencia (todos con aviso `2022-01-01`) | Se interpreta como fecha de aviso desconocida: en Silver queda nula y el siniestro se marca. El resto del registro (póliza, fecha de ocurrencia, montos) es válido y se conserva, porque la siniestralidad se calcula con la fecha de ocurrencia y no con la de aviso. | Advertencia |
| D19 |  estados del payload de movimientos que no corresponden a la entidad (pólizas que pasan a "Aplicado", siniestros que pasan a "Vigente") | Los movimientos no son fuente de verdad del estado. Se usan solo para la última actividad de cada póliza y para trazabilidad. | Informativa |
| D20 |  eventos llegaron más de 30 días después de ocurrir | Los eventos tardíos se procesan igual: la carga se puede repetir sin duplicar y el mes afectado se recalcula. El retraso se mide y se reporta. Los  eventos ingeridos antes de ocurrir son imposibles y se reportan con advertencia. | Informativa |
| D21 | El archivo de polizas trae su propio estado | Se calcula el estado en la fecha de corte a partir de las fechas y se compara con el reportado. | Advertencia |
| D22 | 1.983 de 2.466 siniestros (cerca del 80 %) ocurren fuera de la vigencia de su póliza, antes del inicio o después del fin | Pasan a Silver con advertencia (V1). En Gold el costo se separa en dentro y fuera de vigencia, y solo el de dentro entra a la razón de siniestralidad. | Advertencia |
| D23 |pólizas que lo recaudado supera la prima emitida (prima pendiente negativa) | Se deja como está y se documenta: con datos sintéticos los recaudos no se generaron a partir de la prima. En producción se marcaría como sobrepago. | Informativa |
| D24 |eventos apuntan a una entidad que no existe en Silver, porque quedó en cuarentena o porque el id no corresponde a la entidad (por ejemplo, un evento de póliza con id de recaudo) | El evento se conserva marcado (M1) para no perder trazabilidad. Si la entidad se corrige, la siguiente corrida deja de marcarlo. | Advertencia |
| D25 | Los datos personales de clientes (documento, correo, teléfono, fecha de nacimiento) no los necesita ningún producto Gold | Gold no los incluye. En Bronze y Silver se enmascaran con máscaras de columna de Unity Catalog; solo el grupo `datos_sensibles` los ve completos. | — |
