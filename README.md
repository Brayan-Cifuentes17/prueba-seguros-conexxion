# Prueba técnica Ingeniero de Datos: pólizas y siniestros

Pipeline en Databricks que integra cinco fuentes de una aseguradora (clientes, pólizas, recaudos, siniestros y movimientos), separa los registros con problemas y publica tres productos validados: la vista 360 de cada póliza, la siniestralidad mensual y la calidad del pipeline.

**Tecnología:** Databricks Free Edition (serverless), PySpark, Delta Lake, Unity Catalog, Lakeflow Jobs, GitHub Actions.
**Catálogo y esquema:** `workspace.default`. **Fuentes:** `/Volumes/workspace/default/volume1`.
**Última ejecución exitosa:** _(se completa el día de la entrega con la consulta del final de este archivo)_

## Documentación

| Documento | Contenido |
| --- | --- |
| [docs/architecture/arquitectura.md](docs/architecture/arquitectura.md) | Diagrama, capas, Job, observabilidad, gobierno, CI/CD, incremental, casi tiempo real e IA generativa |
| [docs/data_contract.md](docs/data_contract.md) | Que debe traer cada archivo y que garantiza  |
| [docs/supuestos_y_decisiones.md](docs/supuestos_y_decisiones.md) | Hallazgos del perfilamiento, supuestos y decisiones |

## Estructura

```
src/
  common/           config, logging, tablas de control, gobierno en Unity Catalog
  ingestion/        verificación de fuentes y carga Bronze
  transformations/  fechas, utilidades y preparación de Silver
  quality/          reglas, cuarentena, métricas y umbral
  gold/             productos Gold, reconciliación y publicación
notebooks/
  00_ingesta … 05_publicacion   tareas del Job, en orden
  06_preguntas_negocio          las seis preguntas del punto 4.1
  07_tests                      corre pytest dentro de Databricks
  08_gobierno                   comentarios, etiquetas, máscaras y permisos (una vez por ambiente)
  perfilamiento_fuentes         análisis inicial de los archivos
resources/contratos.json        contratos de las cinco fuentes
tests/                          23 tests con pytest
.github/workflows/ci.yml        CI: compila y corre los tests en cada push y PR
```

## Guía de revisión y reproducción del reto

### Revisar en el workspace compartido 
1. **Job.** En *Jobs & Pipelines* abre `pl_seguros_mensual`. En *Tasks* está el flujo ingesta → condición → bronze → silver → gold → validacion → publicacion. En *Runs* están las  corridas que se tomaron como evidencia: completa, omitida por idempotencia y error controlado con reintentos.
2. **Resultados.** En el *SQL Editor* corre:
   ```sql
   SELECT * FROM workspace.default.vw_poliza_360 LIMIT 10;
   SELECT * FROM workspace.default.reconciliacion WHERE fecha_corte = '2026-08-31';
   ```
3. **Preguntas de negocio.** Abre `notebooks/06_preguntas_negocio`; cada celda responde una pregunta del punto 4.1.
4. **Gobierno.** En *Catalog* → `workspace.default` → `gold_poliza_360` revisa *Lineage*. Consulta `silver_clientes` y verás documento, correo, teléfono y fecha de nacimiento enmascarados.
5. **Código y PR.** En GitHub, el PR de `feature/data-engineering` hacia `dll` con el check de CI en verde.

### Reproducir desde cero en otro workspace 

1. **Carpeta Git.** En *Workspace* → *Create* → *Git folder*, con la URL de este repositorio y la rama `feature/data-engineering`.
2. **Datos.** Crea el volumen `workspace.default.volume1` y sube los cinco CSV.
3. **Pipeline.** Corre en orden los notebooks `00_ingesta` a `05_publicacion` con `fecha_corte = 2026-08-31` en el panel *Parameters*. También puedes crear el Job con las tareas y parámetros descritos en la sección *Operación del Job* de la arquitectura y lanzarlo con *Run now with different parameters*.
4. **Resultado esperado.** 1.490 filas en `gold_poliza_360`, 1.634 en `gold_siniestralidad_mensual` y los 10 controles de `reconciliacion` con `cuadra = true`.
5. **Tests.** Corre `notebooks/07_tests`; debe terminar con `23 passed`. En local, con Java 17: `pip install -r requirements-dev.txt` y `pytest tests`.

## Resultados del corte 2026-08-31

| Fuente | Leídas | Duplicados | Cuarentena | Silver | Rechazo |
| --- | --- | --- | --- | --- | --- |
| clientes | 502 | 1 | 1 | 500 | 0,20 % |
| polizas | 1.502 | 1 | 11 | 1.490 | 0,73 % |
| recaudos | 5.002 | 1 | 67 | 4.934 | 1,34 % |
| siniestros | 2.502 | 1 | 35 | 2.466 | 1,40 % |
| movimientos | 8.002 | 1 | 8 | 7.993 | 0,10 % |

## Última ejecución exitosa

```sql
SELECT run_id, fecha_corte, from_utc_timestamp(max(fin), 'America/Bogota') AS fin_hora_colombia
FROM workspace.default.ctl_ejecuciones
WHERE capa = 'publicacion' AND estado = 'EXITOSO'
GROUP BY run_id, fecha_corte
ORDER BY fin_hora_colombia DESC
LIMIT 1;
```
