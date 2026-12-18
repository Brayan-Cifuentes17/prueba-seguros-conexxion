# Supuestos y decisiones

Registro de las decisiones tomadas a partir del análisis hecho en `notebooks/perfilamiento_fuentes`.

## Severidad de las reglas

- **Bloqueo:** el registro no pasa a Silver y va a la tabla de cuarentena con la regla incumplida, la fecha y el id de la ejecución. El resto del archivo sigue normal.
- **Advertencia:** el registro pasa a Silver marcado y aparece en el reporte de calidad.
- **Informativa:** solo se mide y se reporta.

Umbral por dataset: si más del 5% de las filas de un archivo va a cuarentena, la ejecución se detiene, porque eso indica un problema en la fuente y no registros sueltos. Con los datos actuales ningún archivo pasa del 1%. El umbral es un parámetro.

## Supuestos generales

| ID | Supuesto | Justificación |
|---|---|---|
| S1 | La fecha de corte por defecto es el 31 de agosto de 2026 | Es la fecha más reciente en los datos. En operación, el job del día 5 procesa el corte del último día del mes anterior. |
| S2 | Moneda única COP | Todas las pólizas traen `moneda = COP`. |
| S3 | Las fechas `dd/mm/aaaa` se interpretan con el día primero | Estándar en Colombia. Hay valores que lo confirman, por ejemplo `31/01/1947` y `22/09/1959`, imposibles como mes/día. |
| S4 | Una poliza esta proxima a vencer si le quedan 30 dias o menos de vigencia en la fecha de corte |Queda como parámetro. |
| S5 | Costo incurrido = valor pagado + valor reserva | formula estandar. |
| S6 | Prima devengada del mes = prima × días de vigencia dentro del mes ÷ días totales de vigencia | Reparto lineal de la prima en el tiempo de cobertura. |

## Decisiones por hallazgo

| ID | Hallazgo | Decisión | Severidad |
|---|---|---|---|
| D1 | 1 duplicado exacto en cada archivo | Se conserva en Bronze, que debe ser copia fiel. En Silver se elimina | Informativa |
| D2 | Duplicados por clave (mismo id), que coinciden con los duplicados exactos | Si dos filas tienen el mismo id, se mantiene la de "fecha_actualizacion" más reciente. Si empatan, la de ingesta más reciente, y si siguen empatadas, se decide por el hash de la fila. Así cada ejecución elige siempre el mismo registro. | Informativa |
| D3 | Póliza copiada con otro id (`POL9999998` igual a `POL0000251` en todo lo demás) | Se considera repetida una póliza con el mismo cliente, producto, sucursal, vigencia y prima. Se conserva el id original y la copia va a cuarentena. | Bloqueo |
| D4 | Cliente duplicado con otro id (`CLI999901` igual a `CLI000076`) | La clave de negocio del cliente es tipo y número de documento. Si todo lo demás coincide, se conserva el id original y la copia va a cuarentena. | Bloqueo |
| D5 | Mismo número de documento en clientes con datos distintos o con tipos distintos (NIT en uno, CC o CE en otro) | No se fusionan, porque no hay evidencia suficiente de que sean la misma persona. Pasan a Silver marcados para revisión. | Advertencia |
| D6 |  clientes sin número de documento | Pasan a Silver (el `cliente_id` es válido) marcados como incompletos. | Advertencia |
| D7 | Fechas en tres formatos (`aaaa-mm-dd`, `aaaa/mm/dd`, `dd/mm/aaaa`) | Se identifica el formato con expresiones regulares y se convierte con su patrón a tipo DATE, así que en Silver todas las fechas quedan en un solo tipo. Bronze conserva el texto original para trazabilidad. Una fecha que no se pueda convertir (formato desconocido o fecha imposible, como 30 de febrero) queda nula y se reporta. | Advertencia |
| D8 | primas negativas | Una prima emitida no puede ser negativa, así que es un error de origen. | Bloqueo |
| D9 | recaudos negativos, con estado "Aplicado" | No son reversiones, porque esas tienen estado "Reversado". Un pago aplicado con valor negativo es inconsistente. | Bloqueo |
| D10 |siniestros con valor pagado negativo | Podrían ser recobros, pero ningún campo lo indica, así que se tratan como error. | Bloqueo |
| D11 |  pólizas con fin de vigencia anterior al inicio |  Con una vigencia imposible no se puede calcular exposición ni prima devengada. | Bloqueo |
| D12 |  polizas con clientes inexistentes | Se tratan como dimensión que llega tarde. Pasan a Silver con `cliente_valido = false` y en Gold aparecen con cliente "No identificado". Se conservan su prima, sus recaudos y sus siniestros, para que los indicadores financieros cuadren con la fuente. Se reportan en discrepancias y en `gold_calidad_pipeline`. El id original no se reemplaza, y como la validez se recalcula en cada ejecucion, cuando el cliente llegue la siguiente corrida lo asocia sola. | Advertencia |
| D13 |recaudos y siniestros sin póliza en el archivo | No se pueden asignar a producto ni sucursal, así que van a cuarentena. La validación se hace contra la Silver de pólizas, para que una póliza en cuarentena arrastre también sus recaudos y siniestros. | Bloqueo |
| D14 |pólizas sin producto | Pasan como "No informado", para no perder su prima en los totales. | Advertencia |
| D15 |siniestros sin estado | Pasan como "No informado". | Advertencia |
| D16 |recaudos sin fecha de pago | Sin fecha no se pueden asignar a un período. | Bloqueo |
| D17 |eventos sin fecha | Sin fecha no se pueden ordenar. | Bloqueo |
| D18 |siniestros con fecha de aviso anterior a la de ocurrencia | Se interpreta como fecha de aviso desconocida: en Silver queda nula y el siniestro se marca. El resto del registro (póliza, fecha de ocurrencia, montos) es válido y se conserva, porque la siniestralidad se calcula con la fecha de ocurrencia y no con la de aviso. | Advertencia |
| D19 | Estados del payload de movimientos que no corresponden a la entidad (pólizas que pasan a "Aplicado", siniestros que pasan a "Vigente") | Los movimientos no son fuente de verdad del estado. Se usan solo para la última actividad de cada póliza y para trazabilidad. | Informativa |
| D20 |eventos llegaron más de 30 días después de ocurrir| Los eventos tardíos se procesan igual: la carga se puede repetir sin duplicar y el mes afectado se recalcula. El retraso se mide y se reporta. Los 3 eventos ingeridos antes de ocurrir son imposibles y se reportan. | Informativa |
| D21 | El archivo de pólizas trae su propio estado | Se calcula el estado en la fecha de corte a partir de las fechas y se compara con el reportado. Las diferencias se reportan. | Advertencia |

