# Arquitectura de la solución

La solución toma cinco fuentes de una aseguradora (clientes, pólizas, recaudos, siniestros y movimientos), las lleva por una arquitectura medallion y publica tres productos de datos validados para el negocio: la vista 360 de cada póliza, la siniestralidad mensual y la calidad del pipeline.

La prueba se implementó en un solo ambiente de Databricks Free Edition, con PySpark, Delta Lake, Unity Catalog y un Job de Lakeflow que corre el día 5 de cada mes. Este documento describe lo implementado y, para cada componente, cómo se montaría en un entorno corporativo con Azure. 

## 1. Arquitectura objetivo

![Arquitectura objetivo de la solución](Arquitectura.jpg)

| Componente | Arquitectura objetivo (Azure) | Implementado en la prueba |
| --- | --- | --- |
| Fuentes | Core de pólizas, CRM, pagos, core de siniestros | Cinco CSV entregados |
| Ingesta | Azure Data Factory copia los archivos del mes a ADLS; Event Hubs para eventos en casi tiempo real (opcional) | Archivos cargados en `volume1` |
| Almacenamiento | ADLS Gen2, un contenedor por ambiente, con zonas de entrada, Bronze, Silver y Gold en Delta | Volumen y tablas administradas de Unity Catalog |
| Procesamiento | Azure Databricks con PySpark | Igual, en serverless |
| Calidad | Reglas por severidad, cuarentena, umbral y reconciliación | Igual |
| Orquestación | ADF dispara y supervisa; Lakeflow Jobs ejecuta las capas | Lakeflow Jobs |
| Gobierno | Unity Catalog con grupos de Entra ID, máscaras, linaje, etiquetas y auditoría; secretos en Key Vault | Unity Catalog con usuarios individuales; no hay secretos que guardar |
| Observabilidad | Tablas de control y calidad, *system tables*, Azure Monitor, alertas a correo y Teams | Tablas de control y calidad, alertas por correo |
| Consumo | Vistas publicadas para Power BI, Databricks SQL, Genie y ciencia de datos | Vistas `vw_` y consultas SQL |
| Promoción | Azure DevOps o GitHub, con DEV, LAB y PROD separados | Un ambiente; CI con tests en GitHub Actions |

## 2. Flujo implementado

| Capa | Tablas | Qué hace |
| --- | --- | --- |
| Bronze | `bronze_clientes`, `bronze_polizas`, `bronze_recaudos`, `bronze_siniestros`, `bronze_movimientos` | Guarda cada archivo tal cual, todo como texto, con `_archivo_origen`, `_fecha_ingesta`, `_run_id`, `_fecha_corte` y `_hash_fila` |
| Silver | `silver_*`, `cuarentena`, `calidad_resultados` | Tipa, unifica fechas, deduplica y aplica 28 reglas de calidad. Lo bloqueado va a cuarentena con su motivo |
| Gold | `gold_poliza_360`, `gold_siniestralidad_mensual`, `gold_calidad_pipeline` | Productos para el negocio, sin datos personales |
| Validación | `reconciliacion` | 10 controles de conteo y montos entre capas; si uno no cuadra, el Job se detiene |
| Publicación | `vw_poliza_360`, `vw_siniestralidad_mensual`, `vw_calidad_pipeline` | Vistas que apuntan solo al último corte validado |
| Control | `ctl_ingestas`, `ctl_ejecuciones` | Configuración, último corte exitoso y bitácora de cada etapa |

El código está en `src/` (módulos reutilizables y probados) y los notebooks solo leen parámetros y llaman funciones. La logica se puede reutilizar para otro dominio cambiando contratos y reglas.
![Objetos en Unity Catalog](evidencias/01_catalogo.png)
*Tablas, vistas y funciones de máscara en `workspace.default`.*

## 3. Decisiones principales

**Bronze en texto.** Si se convierte al leer, un valor malo rompe la carga o se pierde. En texto, Bronze es una copia fiel y la conversión se controla en Silver, donde cada fallo queda registrado.

**Idempotencia por corte.** Todas las capas escriben con `replaceWhere` sobre `_fecha_corte`. Correr el mismo corte dos veces reemplaza esa partición en vez de duplicarla. Se probó en Bronze (1.502 filas después de dos cargas) y en el Job completo.

**severidades y reglas.** Bloqueo manda el registro a cuarentena, advertencia lo deja pasar marcado en `_reglas_fallidas`; informativa solo cuenta casos. Si un archivo manda más del 5 % a cuarentena, el proceso se detiene.

**Reconciliación antes de publicar.** Comprueba que llaves y montos de Bronze sean iguales a Silver más cuarentena, y que Gold tenga las mismas pólizas y la misma prima que Silver. Es lo que evita publicar un join que duplicó o perdió filas.

**Publicar con vistas.** El negocio consulta las `vw_`. Si una corrida falla a mitad de camino, las vistas siguen apuntando al último corte bueno y se evita mostrar datos incompletos.

**Siniestralidad.** La prima devengada del mes es prima × días de vigencia en el mes / días totales de vigencia. Los siniestros van al mes de ocurrencia y el costo incurrido es pagado más reserva. Cerca del 80 % de los siniestros ocurre fuera de la vigencia de su póliza; ese costo se reporta aparte y no entra a la razón.

Los supuestos y decisiones de detalle  están en `docs/supuestos_y_decisiones.md`.

### Diseño físico y convención de nombres

| Tema | Decisión | Por qué |
| --- | --- | --- |
| Formato | Delta Lake en todas las capas | Transacciones ACID, control de esquema, `replaceWhere` para reprocesar un corte y *time travel* para revertir |
| Tablas administradas o externas | Administradas por Unity Catalog | El enunciado fija `workspace.default` y en este workspace las tablas quedaron administradas por Unity Catalog, que gestiona el almacenamiento, los permisos y la optimización. En el entorno corporativo serían externas sobre ADLS, para controlar la cuenta de almacenamiento, la retención y el aislamiento por ambiente |
| Particionamiento | Sin particiones físicas | El volumen es pequeño. Particionar tablas pequeñas crea muchos archivos diminutos y empeora las lecturas |
| Estrategia de escritura | `overwrite` con `replaceWhere` por corte en todas las capas; `append` en `calidad_resultados` y `ctl_ejecuciones`, que son historia; `MERGE` en `ctl_ingestas` | Idempotencia: repetir un corte reemplaza solo ese corte. La historia de calidad y de ejecuciones nunca se reescribe |

**Convención de nombres.**

| Prefijo | Uso | Ejemplo |
| --- | --- | --- |
| `bronze_<fuente>` | Copia fiel de una fuente | `bronze_polizas` |
| `silver_<fuente>` | Fuente limpia y validada | `silver_siniestros` |
| `gold_<producto>` | Producto de datos para el negocio | `gold_poliza_360` |
| `vw_<producto>` | Vista publicada del producto | `vw_poliza_360` |
| `ctl_<tema>` | Tabla de control del pipeline | `ctl_ejecuciones` |
| `fn_<propósito>` | Función de Unity Catalog | `fn_mascara_correo` |
| `_<columna>` | Columna técnica agregada por el pipeline | `_run_id`, `_hash_fila` |


Las columnas de negocio conservan el nombre de la fuente, en minúscula y con guion bajo; los pocos renombres (por ejemplo `estado` a `estado_reportado`) están en el contrato de datos.

### Modelo de los productos Gold

| Producto | Granularidad | Clave | Dimensiones | Métricas |
| --- | --- | --- | --- | --- |
| `gold_poliza_360` | Una fila por póliza y corte | `poliza_id` + `_fecha_corte` | Cliente (segmento, ciudad), producto, sucursal, canal | Prima emitida, recaudada y pendiente; pagos aplicados y no aplicados; siniestros y costo dentro y fuera de vigencia; días para vencer |
| `gold_siniestralidad_mensual` | Una fila por mes, producto, sucursal y corte | `mes` + `producto` + `sucursal` + `_fecha_corte` | Mes, producto, sucursal | Pólizas expuestas, prima devengada, siniestros, costo incurrido, razón de siniestralidad, costo fuera de vigencia |
| `gold_calidad_pipeline` | Una fila por dataset, regla y ejecución | `dataset` + `regla_id` + `run_id` | Dataset, regla, dimensión, severidad | Evaluados, fallidos, porcentaje de falla, resultado frente al umbral |

**Dimensiones conformadas.** Producto y sucursal se escriben igual en los dos productos de negocio, y el mes es la dimensión de tiempo de la siniestralidad, así que se pueden cruzar sin transformar. El cliente se conforma por `cliente_id`; si no existe, aparece como "No identificado" en lugar de perder la póliza.

**Vigencias.** El estado de cada póliza se calcula en la fecha de corte a partir de sus fechas (Futura, Vigente, Vencida), salvo Cancelada y Renovada, que se respetan porque no se deducen de las fechas. Una póliza aporta prima devengada solo por los días cubiertos en cada mes, hasta la fecha de corte. Un siniestro cuenta en la razón solo si ocurrió dentro de la vigencia.


### Cómo se trató cada situación intencional de los datos

| Situación (punto 5.1) | Tratamiento |
| --- | --- |
| Duplicados exactos y por clave de negocio | Deduplicación determinística (D1, D2) y copias con otro id a cuarentena (D3, D4) |
| Fechas con formatos distintos | Detección por expresión regular y conversión a DATE (D7, S3) |
| Nulos en campos obligatorios | Bloqueo si impide el cálculo (D16, D17); advertencia si no (D6, D14, D15) |
| Cambios de esquema entre archivos | Contrato: columna faltante detiene la carga; columna nueva se acepta con advertencia (`mergeSchema`) |
| Movimientos tardíos | Se procesan y se miden (D20); el corte se puede reprocesar |
| Pólizas sin cliente y siniestros sin póliza | Póliza: advertencia con cliente "No identificado" (D12). Siniestro: cuarentena (D13) |
| Valores monetarios negativos | Cuarentena (D8, D9, D10) |
| Registros que llegan de nuevo en una reejecución | `replaceWhere` por corte: reemplaza, no duplica |
| Actualizaciones con la misma marca temporal | Desempate por fecha de ingesta y luego por `_hash_fila`, siempre el mismo resultado (D2) |

## 4. Orquestación

### En el entorno corporativo

Hay dos formas de repartir el trabajo entre Azure Data Factory y Databricks:

| | Opción A: ADF orquesta todo | Opción B: ADF ingesta y dispara, Databricks orquesta las capas (recomendada) |
| --- | --- | --- |
| Cómo funciona | El *trigger* vive en ADF. Un pipeline copia de la fuente a la zona de entrada y luego llama un notebook de Databricks por capa (Bronze, Silver, Gold) con actividades encadenadas | El *trigger* vive en ADF. ADF copia los archivos a la zona de entrada y, al terminar, llama al Job de Databricks con la actividad de Job; Lakeflow Jobs ejecuta las capas |
| Ventaja | Un solo lugar para ver todo el flujo | Dependencias, reintentos por tarea, *repair run* y linaje quedan dentro de Databricks, junto al código |
| Desventaja | Cada notebook arranca su propio cómputo | Hay que mirar dos herramientas para el flujo completo  |


Como opcion recomendada podria ser B. ADF orquestaria el conectarse a muchos sistemas origen, mover archivos y esperar a que lleguen. Databricks hace lo suyo: transformar, validar y publicar. ADF recibe el resultado del Job, así que una falla en Databricks también se ve en el monitoreo de ADF.

Con la opción B, el pipeline de ADF sería:

1. *Trigger* programado el día 5 a las 6:00 a. m. (o un *trigger* de evento cuando el archivo llega al contenedor).
2. Copia de cada fuente a `entrada/<fecha_corte>/` en ADLS.
3. Validación de que llegaron los cinco archivos.
4. Actividad de Databricks Job con `fecha_corte` y `modo` como parámetros.
5. Alerta a Teams o correo con el resultado.

### En la prueba (Free Edition)

El enunciado pide la implementación dentro de Databricks, así que el Job `pl_seguros_mensual` cumple los dos papeles: verifica las fuentes (`00_ingesta`) y ejecuta las capas.

| Tarea | Notebook | Depende de | Reintentos | Aviso de duración | Timeout |
| --- | --- | --- | --- | --- | --- |
| ingesta | `00_ingesta` | — | 2, cada 10 min | — | 15 min |
| hay_que_procesar | condición `procesar == true` | ingesta | — | — | — |
| bronze | `01_bronze` | hay_que_procesar (true) | 1, a los 5 min | 10 min | 60 min |
| silver | `02_silver` | bronze | 1, a los 5 min | 10 min | 60 min |
| gold | `03_gold` | silver | 1, a los 5 min | 10 min | 60 min |
| validacion | `04_validacion` | gold | 0 | — | 15 min |
| publicacion | `05_publicacion` | validacion | 0 | — | 15 min |

**Parámetros.** `fecha_corte` (vacía por defecto: último día del mes anterior en hora Colombia), `modo` (`normal` o `reproceso`), `run_id` (`{{job.run_id}}`, el mismo en todas las tareas), además de ambiente, catálogo, esquema y ruta de fuentes. Ninguna ruta, fecha ni ambiente está escrita en el código.

**Programación.** Con zona `America/Bogota`. Máximo una ejecución a la vez, para que dos corridas no escriban el mismo corte.

**Reintentos.** La ingesta reintenta más porque un archivo puede llegar tarde. Validación y publicación no reintentan: si la reconciliación no cuadra, repetir no lo arregla.

**Timeouts.** Están en unas 60 veces la duración normal, para cortar solo tareas colgadas. El crecimiento de volumen se detecta con el aviso de duración, que alerta sin detener.

**Alertas.** Correo al fallar cualquier tarea y al superar el aviso de duración.

**Recuperación.** Si falla una tarea, las siguientes no corren y las vistas siguen en el último corte bueno. Se corrige la causa y se usa *Repair run*, que vuelve a correr solo las tareas fallidas con el mismo `run_id`. Como todo es idempotente, repetir una etapa no duplica nada.

**Backfill.** Se lanza el Job con `fecha_corte` de cada mes pendiente y `modo = reproceso`, uno a la vez. Hoy los archivos se leen de una ruta fija; para un backfill real cada corte debe tener su carpeta (`entrada/2026-08-31/…`), como en la opción B.
![Tareas del Job](evidencias/02_job_tareas.png)
*Job `pl_seguros_mensual`: 7 tareas con dependencias explícitas y una condición que evita reprocesar un corte ya publicado.*

![Programación del Job](evidencias/03_job_programacion.png)
*Programado el día 5 de cada mes a las 6:00 a. m., hora Colombia.*

**Evidencias del 19 de diciembre de 2026.**

| Corrida | Parámetros | Resultado |
| --- | --- | --- |
| 289655780334240 | corte 2026-08-31, reproceso | 7 tareas exitosas en unos 3,5 minutos |
| 740685689489965 | corte 2026-08-31, normal | Se detiene en la condición: "corte ya publicado" |
| 11527609840595 | corte 2026-07-31, ruta inexistente | Falla en ingesta tras 2 reintentos, con el archivo y la ruta en el mensaje; las demás tareas no corren |
| 229643610107400 | corte 2026-08-31, reproceso (corrida final del 20 de diciembre) | 7 tareas exitosas; última ejecución publicada |

![Corridas del Job](evidencias/04_job_corridas.png)
*Las tres corridas de evidencia: completa, omitida por idempotencia y con error controlado.*

![Error controlado](evidencias/05_job_error.png)
*La ingesta falla con la ruta y el archivo en el mensaje, reintenta dos veces y las tareas siguientes no corren.*

### Control de ingestas y checkpoint de cada fuente

Cada fuente tiene una fila en la tabla de control de ingestas. Ahí se ve cuándo cargó por última vez, cada cuánto debería cargar y desde dónde debe continuar. Es lo primero que revisa operación cuando un tablero no muestra datos recientes: se busca la fuente y se ve, por ejemplo, que una fuente diaria cargó por última vez el 17 de diciembre y lleva dos días atrasada.

**Tipos de carga.**

| Tipo | Qué hace | Cuándo usarlo | Checkpoint que guarda |
| --- | --- | --- | --- |
| Full | Trae la carga completa de la fuente, borra lo que había para ese corte y lo reescribe (`replaceWhere` por `_fecha_corte`) | Fuentes pequeñas o que se actualizan no tan segudo. | `ultimo_corte_exitoso` |
| Delta (incremental) | Trae solo lo creado o modificado después del último checkpoint y lo integra con `MERGE` por llave: actualiza lo que existe e inserta lo nuevo | Fuentes grandes con una columna confiable de actualización, como `fecha_actualizacion` y qye esta trayendo cambios o adiciones constantemente | `ultimo_watermark` o `checkpoint`: el valor más alto de esa columna ya procesado |

**Frecuencia.** Cada contrato declara la frecuencia esperada de su fuente (diaria o mensual). Con ella y la última carga exitosa se calcula si la fuente está al día:

| Frecuencia | Se considera atrasada cuando… |
| --- | --- |
| Diaria | Pasó más de 1 día desde la última carga exitosa |
| Mensual | Ya pasó el día de ejecución (día 5) y el último corte exitoso no es el del mes anterior |

**Tabla de control en el entorno corporativo.**

| Columna | Ejemplo | Para qué sirve |
| --- | --- | --- |
| dataset | `recaudos` | Fuente |
| frecuencia | `diaria` | Define el atraso permitido |
| tipo_carga | `delta` | Full o delta |
| columna_watermark | `fecha_actualizacion` | Solo para delta |
| ultimo_watermark | `2026-12-17 23:58:10` | Desde dónde sigue la próxima carga delta |
| ultimo_corte_exitoso | `2026-12-17` | Último periodo cargado completo |
| ultima_ejecucion_exitosa | `2026-12-18 06:12` | Cuándo terminó la última carga buena |
| ultimo_run_id | `289655780334240` | Lleva a la ejecución en la bitácora |
| dias_sin_cargar | `2` | Calculado: hoy menos la última ejecución exitosa |
| estado | `ATRASADA` | `AL_DIA`, `ATRASADA` o `INACTIVA` |
| activo | `true` | Desactivar una fuente sin tocar código |

El checkpoint solo avanza cuando la carga termina bien. Si falla, se queda donde estaba y la siguiente ejecución vuelve a traer desde ese punto, así que no se pierden datos. Para reprocesar se mueve el checkpoint hacia atrás y se corre en modo `reproceso`.

Una alerta diaria revisa la tabla y avisa las fuentes en estado `ATRASADA`. Así el problema se ve antes de que lo note el negocio.

**En la prueba.** `ctl_ingestas` ya guarda por fuente el archivo, el tipo de carga, si está activa, el último corte exitoso, el último `run_id` y la fecha de actualización, y solo se actualiza cuando la carga de Bronze termina bien. La vista `vw_estado_ingestas` agrega los días sin cargar y el estado con la regla mensual, porque las cinco fuentes de la prueba son mensuales y full. 
![Estado de las fuentes](evidencias/06_estado_ingestas.png)
*`vw_estado_ingestas` detecta que las cinco fuentes no tienen el corte de noviembre y las marca como atrasadas.*

## 5. Gobierno y catálogo

### En el entorno corporativo

**Organización del catálogo.** Un solo metastore de Unity Catalog para la región, con un catálogo por ambiente (`dev_seguros`, `lab_seguros`, `prod_seguros`) y un esquema por capa (`bronze`, `silver`, `gold`, `control`). Así un permiso se da por capa: un analista recibe `SELECT` sobre `gold` sin tocar `bronze`. En la prueba todo está en `workspace.default`, porque así es el requisito.

**Almacenamiento.** Cada catálogo apunta a su propio contenedor de ADLS mediante una *external location* con identidad administrada. Ningún usuario tiene llaves del storage: el acceso pasa siempre por Unity Catalog.

**Identidades y roles.** Los grupos se crean en Entra ID. 

| Grupo | Permisos en PROD |
| --- | --- |
| `ing_datos` | Despliega por CI/CD; lectura en todas las capas; sin escritura manual en PROD |
| `sp_pipeline_prod` (*service principal*) | Dueño de las tablas; único que escribe |
| `analistas` | `SELECT` en Silver y Gold, con datos personales enmascarados |
| `negocio` | `SELECT` solo en las vistas `vw_` |
| `datos_sensibles` | Ve los datos personales sin máscara (servicio al cliente, cumplimiento) |
| `auditoria` | Lectura de tablas de control y de los registros de auditoría |

**Clasificación y datos sensibles.** Etiquetas `pii` en columnas, `sensibilidad` en tablas y máscaras de columna en Unity Catalog. Las máscaras viajan con la tabla: aplican en SQL, notebooks, Power BI y Genie sin que cada herramienta las implemente.

**Secretos.** Credenciales de fuentes en Azure Key Vault, leídas desde un *secret scope*. Nada en código ni en variables del repositorio.

**Linaje y auditoría.** Unity Catalog registra el linaje por columna y cada acceso en `system.access.audit`. Con eso se responde quién consultó qué y de dónde viene cada dato.

### En la prueba (Free Edition)

Implementado en `src/common/gobierno.py` y aplicado con el notebook `08_gobierno`:

| Rol | Permisos |
| --- | --- |
| Pipeline (propietario) | Dueño de las tablas; único que escribe |
| Evaluadores | `USE CATALOG`, `USE SCHEMA`, `BROWSE` y `SELECT` en las 18 tablas y 3 vistas. Can view en el Job y en la carpeta Git. Sin `MODIFY` ni `CREATE` y sin acceso al volumen con los CSV crudos |
| Grupo `datos_sensibles` | Ve los datos personales sin máscara. Queda vacío |

Documento, correo, teléfono y fecha de nacimiento tienen etiqueta `pii` y máscara en `bronze_clientes` y `silver_clientes`: se ven como `****0545`, `c***@ejemplo.com`, `*******325` y solo el año de nacimiento. El JSON de los clientes en cuarentena también se oculta. Gold no lleva datos personales. Cada tabla tiene comentario y etiquetas de capa, dominio, propietario y sensibilidad. Las máscaras se probaron con el Job corriendo encima: las escrituras siguen funcionando.

No hay credenciales en el código ni en el repositorio. El `.gitignore` excluye `.env`, `*.secret`, datos y checkpoints, y la conexión con GitHub usa la app de Databricks.
![Datos personales enmascarados](evidencias/07_mascaras.png)
*`silver_clientes` vista por un usuario fuera del frupo 'datos sensibles'`.*


## 6. Observabilidad

### En el entorno corporativo

| Nivel | Qué se mira | Herramienta |
| --- | --- | --- |
| Orquestación | ¿Llegaron los archivos? ¿Corrió el pipeline? | Monitoreo de ADF y Azure Monitor |
| Ejecución | Duración, filas leídas, escritas y rechazadas por etapa | `ctl_ejecuciones` y `system.lakeflow` |
| Calidad | Reglas incumplidas, porcentaje de rechazo y tendencia por mes | `gold_calidad_pipeline` y un tablero de calidad |
| Consistencia | ¿Cuadran las capas? | `reconciliacion` |
| Costo | Consumo por Job y por ambiente | `system.billing.usage` |
| Acceso | Quién consultó qué | `system.access.audit` |



### En la prueba

| Pregunta | Dónde se responde |
| --- | --- |
| ¿Qué corrió, cuándo, cuánto tardó y con cuántas filas? | `ctl_ejecuciones` (una fila por etapa y dataset, con `run_id`) |
| ¿Cuál es el último corte exitoso de cada fuente? | `ctl_ingestas` |
| ¿Qué reglas fallaron y cuántos registros? | `calidad_resultados` y `gold_calidad_pipeline` |
| ¿Qué registros se apartaron y por qué? | `cuarentena` |
| ¿Cuadran las capas? | `reconciliacion` |
| ¿De dónde viene un dato? | Linaje de Unity Catalog y las columnas `_archivo_origen`, `_run_id`, `_hash_fila` |

Cada línea de log lleva el `run_id`, y los errores dicen dataset, ruta, corte y motivo. Las alertas llegan por correo. Las consultas de las seis preguntas de negocio y la trazabilidad de un registro están en `notebooks/06_preguntas_negocio`.

![Bitácora de una ejecución](evidencias/10_bitacora.png)
*Todas las etapas de una ejecución con el mismo `run_id`, las filas procesadas y la hora de fin.*

![Cuarentena](evidencias/11_cuarentena.png)
*Registros apartados con su regla, el registro original y la ejecución que los apartó.*

![Reconciliación](evidencias/12_reconciliacion.png)
*Los 10 controles de conteo y montos cuadran entre capas.*

![Trazabilidad de un registro](evidencias/13_trazabilidad.png)
*La póliza POL0001477 conserva la misma huella `_hash_fila` en Bronze y Silver y el mismo `run_id` hasta la vista publicada.*

## 7. Ambientes y promoción

### Ambientes

| Ambiente | Propósito | 
| --- | --- | 
| DEV | Desarrollo y pruebas del equipo | 
| LAB | Pruebas integrales con volumen parecido al real; cumple el papel de QA |
| PROD | Operación y consumo del negocio |

**Aislamiento.** Cada ambiente tiene su workspace, su catálogo y su contenedor de ADLS. Los grupos de DEV no tienen permisos en los catálogos de LAB ni de PROD, así que un error en desarrollo no puede tocar datos productivos. El código es el mismo en los tres: catálogo, esquema, rutas y ambiente son parámetros.

### Promoción

Ningún cambio sube de ambiente sin aprobación de pares y sin evidencia de que funciona, esto para un mejor control.

| Paso | Disparador | Evidencia que se exige | Aprobación |
| --- | --- | --- | --- |
| DEV | PR de la rama de trabajo hacia `dll` | CI en verde (compilación y tests) | Aprobación de un par |
| LAB | PR de `dll` hacia `lab` | Corrida del Job en LAB con capturas de prueba | Aprobación de dos pares |
| PROD | PR de `lab` hacia `PDN` | La evidencia de LAB, la lista de cambios y que no hay errores | Líder|

**Qué se promueve.** El código (`src/`, notebooks, tests) va por Git. Los objetos (Job, tareas, parámetros, programación y permisos) se definen como código con Databricks Asset Bundles: un `databricks.yml` con un *target* por ambiente (`bundle deploy -t dev`, `-t lab`, `-t prod`). Los comentarios, etiquetas, máscaras y permisos se aplican con `src/common/gobierno.py` en cada ambiente. Las tablas las crea el propio pipeline en su primera corrida. Así nada se crea a mano en PROD.


**Rollback.**
- *Código:* se vuelve a desplegar la versión anterior del bundle desde su etiqueta en Git. Toma minutos y no toca datos.
- *Datos:* Delta guarda versiones, así que `RESTORE TABLE … TO VERSION AS OF` devuelve una tabla a su estado antes de la corrida. Las vistas `vw_` solo cambian después de una validación exitosa, de modo que el negocio no ve una corrida mala mientras se revierte.

**Auditoría.** Cada cambio queda en el historial de Git con su PR, sus revisores y su evidencia. Cada despliegue queda en el historial del pipeline de CI/CD. Cada ejecución queda en `ctl_ejecuciones` con su `run_id`, que coincide con el de Databricks. Cada acceso a datos queda en `system.access.audit`.

### GitHub o Azure DevOps

 En la prueba se usó GitHub con GitHub Actions; pero siguiendo las tecnologias que se usan en el entorno una opcion mejor seria Azure DevOps. El diseño funciona igual con cualquiera:

| Necesidad | GitHub | Azure DevOps |
| --- | --- | --- |
| Repositorio | GitHub | Azure Repos |
| CI (tests en cada PR) | GitHub Actions (`.github/workflows/ci.yml`) | Azure Pipelines (`azure-pipelines.yml`) |
| Revisores obligatorios | Ramas protegidas | Políticas de rama |
| Aprobación antes de desplegar | *Environments* con revisores | *Environments* con aprobaciones y *checks* |
| Autenticación sin secretos | Federación OIDC con Entra ID | Conexión de servicio con federación de identidad |
| Integración con Azure y Entra ID | Buena | Nativa |



**Lo implementado hoy** es la integración continua: GitHub Actions compila `src/` y corre los 23 tests en cada push a `feature/data-engineering` y en cada PR hacia `dll`. Los mismos tests corren en Databricks con `notebooks/07_tests`.

![CI en GitHub Actions](evidencias/14_ci_github.png)
![Tests en Databricks](evidencias/15_tests_databricks.png)
*Los mismos 23 tests corren en GitHub Actions en cada push y PR, y dentro de Databricks.*

## 8. Carga incremental (diseño)

Hoy cada fuente llega completa por corte (`tipo_carga: "full"`). La tabla de control de la sección 4 ya contempla el tipo delta. Para fuentes grandes el contrato agregaría `tipo_carga: "delta"` y `columna_watermark` (por ejemplo `fecha_actualizacion`), y `ctl_ingestas` guardaría `ultimo_watermark o checkpoint`. Bronze leería solo lo posterior a esa marca y Silver haría `MERGE` por llave, quedándose con la versión más reciente con la misma regla de desempate que ya usa la deduplicación. 

## 9. Casi tiempo real para movimientos (opcional, diseño)

Los movimientos vienen de un bus de eventos y son los que más se benefician de procesarse continuamente: hoy 2.470 eventos llegan más de 30 días tarde y 3 aparecen ingeridos antes de ocurrir.

| Tema | Diseño |
| --- | --- |
| Fuente y contrato | Event Hubs, o archivos JSON que llegan a `entrada/movimientos/`. El contrato es el mismo de `contratos.json`, con `payload` como estructura y `evento_id` como llave |
| Lectura | Auto Loader (`cloudFiles`) con esquema esperado; las columnas desconocidas van a `_rescued_data` en vez de romper la carga |
| Checkpointing y garantía | Un *checkpoint* de streaming por flujo en ADLS (distinto del checkpoint de control de la sección 4: este lo usa Spark internamente para saber hasta dónde leyó). Con escritura Delta, el procesamiento es exactamente una vez: si el flujo cae, retoma desde el último lote confirmado |
| Duplicados | `dropDuplicatesWithinWatermark("evento_id")` en el flujo, y `MERGE` por `evento_id` en Silver para los que lleguen fuera de la ventana |
| Tardíos y fuera de orden | *Watermark* de 30 días sobre `fecha_evento`, definida con el negocio a partir de lo que muestra D20. Lo que llega dentro de la ventana se integra; lo que llega después va a cuarentena para revisión. El orden se resuelve con `secuencia` y `fecha_evento`, no con el orden de llegada |
| Cuarentena  | Los eventos que fallan reglas de bloqueo, que no se pueden leer o que llegan fuera de la ventana se escriben en `cuarentena_eventos`, con el motivo y el mensaje original |
| Reglas de calidad | Las mismas de Silver: `evaluar()` trabaja columna a columna y sirve igual sobre un flujo |
| Integración con Silver y Gold | El flujo alimenta `bronze_movimientos` y `silver_movimientos`. `gold_poliza_360` actualiza la última actividad cada hora; la siniestralidad sigue mensual, porque así se analiza |
| Observabilidad y recuperación | Métricas de cada lote (filas, latencia, retraso del *watermark*) en una tabla de control; alerta si el retraso pasa un umbral. Para recuperar, se reinicia desde el *checkpoint*; para reprocesar, se borra el *checkpoint* y se relee desde la fuente |
| Costo y operación | `trigger(availableNow=True)` cada 15 minutos en lugar de un clúster encendido todo el tiempo: latencia de minutos a costo cercano al de un lote. Si el negocio necesitara segundos, se pasaría a un flujo continuo y su costo |

Free Edition permite Auto Loader con `availableNow` sobre volúmenes, pero no conexión a Event Hubs ni flujos continuos. Por eso esto queda como diseño.

## 10. Habilitación para IA generativa (opcional, diseño)



| Tema | Cómo se resuelve |
| --- | --- |
| Datos autorizados | El asistente (Genie en Databricks) solo ve las vistas `vw_`. No ve Bronze, Silver ni cuarentena |
| Semántica y metadatos | Comentarios en tablas y columnas, el diccionario de `docs/data_contract.md`, definiciones de negocio (prima devengada, costo incurrido, razón de siniestralidad) y las seis preguntas de negocio como consultas de ejemplo |
| Control de acceso | Genie consulta con la identidad de quien pregunta, así que aplican los mismos permisos de Unity Catalog |
| Datos sensibles | Gold no tiene datos personales y las máscaras aplican también a lo que consulta el asistente |
| Frescura y trazabilidad | Cada vista lleva `_fecha_corte` y `_run_id`. El asistente debe indicar el corte de la respuesta, y con el `run_id` se llega a la ejecución que produjo el dato |
| Datos no certificados | Solo se exponen vistas publicadas, que existen después de pasar la reconciliación. Un corte sin validar nunca llega al asistente |
| Auditoría y costos | Cada pregunta y la consulta SQL que generó quedan registradas; `system.access.audit` y `system.billing.usage` permiten revisar uso y costo por usuario |

Esto no quedó solo como diseño: se montó un espacio de Genie sobre las cuatro vistas publicadas (ver *Valor agregado*). Ante una pregunta por datos personales, responde que no tiene esa información:

![Genie y datos sensibles](evidencias/20_genie_datos_sensibles.png)

## Valor agregado

Además de lo que pide el enunciado, se construyó lo siguiente:

| Qué | Para qué |
| --- | --- |
| Dashboard ejecutivo | Indicadores del corte, siniestralidad por mes y producto, calidad y estado de las fuentes, en una sola pantalla |
| Asistente con Genie | Preguntas en español sobre las vistas publicadas, con definiciones de negocio y control de datos sensibles |
| Verificación de fuentes antes de cargar | El Job se detiene al inicio, con un mensaje claro, si falta un archivo o una columna |
| Publicación con vistas | El negocio nunca ve una corrida a medias |
| Reconciliación de montos, no solo de conteos | Detecta joins que duplican o pierden valor |
| Estado de las fuentes (`vw_estado_ingestas`) | Muestra qué fuente está atrasada y cuántos días lleva sin cargar |
| Trazabilidad de un registro y de un lote | Lleva cualquier dato publicado hasta su archivo y su ejecución |
| Gobierno como código (`src/common/gobierno.py`) | Comentarios, etiquetas, máscaras y permisos repetibles en cada ambiente |
| CI en GitHub Actions y alternativa en Azure DevOps | Los tests corren solos en cada cambio, en cualquiera de las dos plataformas |

### Dashboard ejecutivo

Construido sobre las vistas `vw_`, así que solo muestra datos validados y respeta los permisos de Unity Catalog.

![Dashboard ejecutivo](evidencias/16_dashboard.png)

### Asistente conversacional con Genie

El espacio ve solo las cuatro vistas publicadas. Tiene instrucciones con las definiciones de negocio (prima devengada, costo incurrido, cómo calcular la razón sin promediar), consultas SQL de ejemplo y la regla de no responder sobre datos personales.

![Respuesta de Genie](evidencias/17_genie_respuesta.png)

## 11. Restricciones del entorno y lo que no se implementó

| Restricción o componente | Qué pasó en la prueba | Cómo se resolvería en un entorno corporativo |
| --- | --- | --- |
| Carga incremental | Diseñada, no implementada | Sección 8 |
| Casi tiempo real | Diseñado, no implementado | Sección 9 |
| IA generativa | Diseñada | Sección 10 |

## 13. Deuda técnica

- Carpeta de fuentes por fecha de corte para hacer backfill con archivos históricos.
- Regla de advertencia para payloads JSON que no se puedan leer 
- Marcar sobrepagos: en muchas pólizas lo recaudado supera la prima emitida.
