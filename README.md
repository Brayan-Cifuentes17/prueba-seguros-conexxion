# Prueba técnica Ingeniero de Datos: pólizas y siniestros
**Autor:** Brayan Alejandro Cifuentes Quiroga 
**Proceso:** Prueba Técnica - Ingeniero de Datos - Conexxión SURA ·  diciembre de 2026

Pipeline en Databricks que integra cinco fuentes de una aseguradora (clientes, pólizas, recaudos, siniestros y movimientos), separa los registros con problemas y publica tres productos validados: la vista 360 de cada póliza, la siniestralidad mensual y la calidad del pipeline.

**Tecnología:** Databricks Free Edition (serverless), PySpark, Delta Lake, Unity Catalog, Lakeflow Jobs, GitHub Actions.

**Catálogo y esquema:** `workspace.default`. 

**Fuentes:** `/Volumes/workspace/default/volume1`.

**Última ejecución exitosa:** Job `pl_seguros_mensual`, ejecución `229643610107400`, 20 de diciembre de 2026 a las 11:35 p. m. (hora Colombia), corte 2026-08-31.

## En cifras

| | |
| --- | --- |
| Filas procesadas | 17.510 leídas · 17.383 en Silver · 122 en cuarentena |
| Reglas de calidad | 28 (10 de bloqueo, 15 de advertencia, 3 informativas)  |
| Reconciliación | 10 controles de conteo y montos entre capas, todos cuadran |
| Job | 7 tareas · día 5 de cada mes, 6:00 a. m. hora Colombia · unos 3,5 minutos por corrida |
| Pruebas | 23 tests en GitHub Actions y en Databricks |

## Documentación

| Documento | Contenido |
| --- | --- |
| [docs/architecture/arquitectura.md](docs/architecture/arquitectura.md) | Arquitectura objetivo y lo implementado: capas, orquestación, gobierno, observabilidad, ambientes y promoción, carga incremental, casi tiempo real, IA generativa, riesgos y evidencias |
| [docs/data_contract.md](docs/data_contract.md) | Qué debe traer cada archivo y qué garantiza Silver a cambio |
| [docs/reglas_calidad.md](docs/reglas_calidad.md) | Las 28 reglas con su dimensión, severidad y resultado |
| [docs/supuestos_y_decisiones.md](docs/supuestos_y_decisiones.md) | Hallazgos del perfilamiento, supuestos, decisiones y deuda técnica |

## Estructura

```
src/
  common/           configuración, logging, tablas de control y gobierno en Unity Catalog
  ingestion/        verificación de fuentes y carga Bronze
  transformations/  fechas, utilidades y preparación de Silver
  quality/          reglas, cuarentena, métricas y umbral
  gold/             productos Gold, reconciliación y publicación
notebooks/
  00_ingesta … 05_publicacion   tareas del Job, en orden
  06_preguntas_negocio          las seis preguntas del punto 4.1 y la trazabilidad
  07_tests                      corre pytest dentro de Databricks
  08_gobierno                   comentarios, etiquetas, máscaras y permisos 
  perfilamiento_fuentes         análisis inicial de los archivos
resources/contratos.json        contratos de las cinco fuentes
tests/                          23 tests con pytest
docs/                           arquitectura, evidencias, contratos, reglas y supuestos
.github/workflows/ci.yml        CI en GitHub Actions: compila y corre los tests en cada push y PR
azure-pipelines.yml             el mismo CI para Azure DevOps
requirements.txt                dependencias versionadas (requirements-dev.txt agrega pytest)
```

## Guía de revisión y reproducción 

### Revisar en el workspace compartido 

1. **Job.** En *Jobs & Pipelines* abre `pl_seguros_mensual`. En *Tasks* está el flujo ingesta → condición → bronze → silver → gold → validacion → publicacion. En *Runs* están las corridas de evidencia: completa, omitida por idempotencia y con error controlado y reintentos.
2. **Resultados.** En el *SQL Editor* corre:
   ```sql
   SELECT * FROM workspace.default.vw_poliza_360 LIMIT 10;
   SELECT * FROM workspace.default.reconciliacion WHERE fecha_corte = '2026-08-31';
   SELECT * FROM workspace.default.vw_estado_ingestas;
   ```
3. **Preguntas de negocio y trazabilidad.** Abrir `notebooks/06_preguntas_negocio`: cada sección responde una pregunta del punto 4.1, y las dos últimas siguen la póliza POL0001477 desde el archivo hasta la vista publicada.
4. **Gobierno.** En *Catalog* → `workspace.default` → `gold_poliza_360` revisar *Lineage*. Consultar `silver_clientes`: documento, correo, teléfono y fecha de nacimiento aparecen enmascarados.
5. **Dashboard y Genie.** En *Dashboards* abrir `Pólizas y siniestros`. En *Genie* abrir `Asistente pólizas y siniestros` y preguntar, por ejemplo, "¿qué sucursal tuvo la mayor razón de siniestralidad en julio de 2026?".
6. **Código y PR.** En GitHub, el PR de `feature/data-engineering` hacia `dll` con el check de CI en verde.

### Reproducir desde cero en otro workspace 

1. **Carpeta Git.** En *Workspace* → *Create* → *Git folder*, con la URL de este repositorio y la rama `feature/data-engineering`.
2. **Datos.** Crear el volumen `workspace.default.volume1` y subir los cinco CSV.
3. **Pipeline.** Correr en orden los notebooks `00_ingesta` a `05_publicacion` con `fecha_corte = 2026-08-31` en el panel *Parameters*. También se puede crear el Job con las tareas y parámetros de la sección 4 de la arquitectura y lanzarlo con *Run now with different parameters*.
4. **Resultado esperado.** 1.490 filas en `gold_poliza_360`, 1.634 en `gold_siniestralidad_mensual` y los 10 controles de `reconciliacion` con `cuadra = true`.
5. **Tests.** Correr `notebooks/07_tests`; debe terminar con `23 passed`. En local, con Java 17: `pip install -r requirements-dev.txt` y `pytest tests`.
6. **Gobierno (opcional).** Correr `notebooks/08_gobierno` para aplicar comentarios, etiquetas y máscaras. Para dar permisos de lectura, escribir los usuarios en el parámetro `evaluadores`.

## Resultados del corte 2026-08-31

| Fuente | Leídas | Duplicados | Cuarentena | Silver | Rechazo |
| --- | --- | --- | --- | --- | --- |
| clientes | 502 | 1 | 1 | 500 | 0,20 % |
| polizas | 1.502 | 1 | 11 | 1.490 | 0,73 % |
| recaudos | 5.002 | 1 | 67 | 4.934 | 1,34 % |
| siniestros | 2.502 | 1 | 35 | 2.466 | 1,40 % |
| movimientos | 8.002 | 1 | 8 | 7.993 | 0,10 % |

## Valor agregado al reto

- **Dashboard ejecutivo** sobre las vistas publicadas: indicadores del corte, siniestralidad, calidad y estado de las fuentes.
- **Asistente en Genie** que responde en español solo con datos certificados, con definiciones de negocio y sin acceso a datos personales.
- **Estado de las fuentes** (`vw_estado_ingestas`): última carga exitosa, días sin cargar y si cada fuente está al día.
- **Trazabilidad** de un registro y de un lote, desde el archivo hasta la vista publicada.
- **CI en dos plataformas:** GitHub Actions y Azure DevOps.

## Cómo consultar la última ejecución exitosa

```sql
SELECT run_id, fecha_corte, from_utc_timestamp(max(fin), 'America/Bogota') AS fin_hora_colombia
FROM workspace.default.ctl_ejecuciones
WHERE capa = 'publicacion' AND estado = 'EXITOSO'
GROUP BY run_id, fecha_corte
ORDER BY fin_hora_colombia DESC
LIMIT 1;
```
