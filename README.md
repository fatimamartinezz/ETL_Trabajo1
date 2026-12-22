# ETL_Trabajo1 · Pipeline de ingesta, calidad y modelado del dato

Trabajos 1 y 2 de ETL · Máster Universitario en Ciencia de Datos e IA (2026-27)
Fátima Martínez Luna · María Pérez García

## Dominio

Pipeline en Databricks que ingiere, depura y modela tres fuentes abiertas para estudiar la accesibilidad a la vivienda en España: **precio de la vivienda**, **renta de los hogares** y **eficiencia energética** de los edificios. Periodo común de análisis: 2015-2024 (Silver conserva todo el histórico).

Preguntas de negocio que responde el modelo (notebook `07`):

1. ¿Cómo evoluciona el precio de la vivienda?
2. ¿Se relaciona con la renta de los hogares?
3. ¿Dónde se necesitan más años de renta para comprar una vivienda de 80 m²?
4. ¿Qué relación hay entre la calificación energética y el precio en Castilla y León?
5. ¿Cómo ha evolucionado la accesibilidad desde 2015? (usa el historial SCD2 de provincia)

## Fuentes y licencias

| Fuente | Formato | Licencia | Acceso |
|---|---|---|---|
| MIVAU · Valor tasado de la vivienda | CSV | CC BY 4.0 | [CSV](https://cdn.mivau.gob.es/portal-web-mivau/Datos_MIVAU/CSV/VDP006_01.csv) |
| INE · Renta media y mediana (tabla 53689) | API REST JSON | CC BY 4.0 | [API](https://servicios.ine.es/wstempus/jsCache/es/DATOS_TABLA/53689?tip=AM) |
| Junta de Castilla y León · Certificados de eficiencia energética | CSV | CC BY 4.0 | [Portal](https://analisis.datosabiertos.jcyl.es/explore/assets/certificados-de-eficiencia-energetica/view/) |

Los datos no se incluyen en el repositorio (ver `.gitignore`).

## Arquitectura

ELT por lotes en Databricks (Delta Lake, PySpark, Unity Catalog) con arquitectura medallion:

```
RAW (volumen) → BRONZE → SILVER → GOLD (modelo dimensional) → consultas de negocio
```

| Capa | Contenido |
|---|---|
| RAW | Ficheros originales (CSV y JSON) en el volumen `raw` |
| Bronze | Datos tal cual llegan, con `_source_file`, `_ingest_ts` y `_origen` |
| Silver | Datos depurados, tablas de cuarentena y restricciones CHECK |
| Gold | Modelo dimensional (constelación de hechos), vista de negocio y comprobaciones automáticas |

Los diagramas de arquitectura y del modelo en estrella están en `docs/` [CONFIRMAR nombres y ruta de los ficheros].

## Estructura

| Notebook | Contenido |
|---|---|
| `00_config.ipynb` | Catálogo, esquema, volumen, rutas y parámetros (widgets `catalog`, `schema`, `fecha_proceso`, `run_id`) |
| `01_extraccion_bronze.ipynb` | Ingesta de las 3 fuentes → tablas `bronze_*` |
| `02_perfilado_datos.ipynb` | Perfilado y diagnóstico de calidad |
| `03_transformacion_silver.ipynb` | Limpieza, cuarentena, restricciones CHECK → tablas `silver_*` |
| `04_metricas_calidad.ipynb` | Métricas antes/después y comprobaciones automáticas |
| `05_modelado_gold.ipynb` | Dimensiones, hechos, SCD2 de provincia, carga incremental con MERGE y prueba de idempotencia → tablas `dim_*`, `fact_*` y vista `vw_esfuerzo_vivienda` |
| `06_calidad_gold.ipynb` | Comprobaciones automáticas de calidad sobre gold |
| `07_consultas_negocio.ipynb` | Las cinco consultas de negocio en SQL (con funciones de ventana y consulta sobre el historial SCD2) |
| `muestras/` | Copia de respaldo de la respuesta de la API (`renta_ine_fallback.json`) |

## Modelo dimensional (gold)

Constelación de **3 hechos** y **7 dimensiones**, con claves sustitutas deterministas (`xxhash64`) y miembro desconocido con clave −1.

| Tabla | Tipo | Grano / clave | Carga | SCD |
|---|---|---|---|---|
| `fact_vivienda` | Hecho | provincia × año × trimestre × régimen | MERGE | No aplica |
| `fact_renta` | Hecho | serie del INE × año | MERGE | No aplica |
| `fact_certificados` | Hecho | un certificado vigente por fila | MERGE | No aplica |
| `dim_fecha` | Dimensión conformada | día (generada con `sequence()` y `explode()`) | Reconstruida | 0 |
| `dim_provincia` | Dimensión conformada | provincia (versionada por `tramo_renta`) | MERGE | 2 |
| `dim_regimen`, `dim_indicador_renta`, `dim_municipio` | Dimensiones | código de origen | MERGE | 1 |
| `dim_calificacion` | Dimensión con roles | calificación energética (4 roles) | MERGE | 1 |
| `dim_tipologia_edificio` | Dimensión junk | combinación de atributos del edificio | MERGE | 1 |

Decisiones relevantes:

- **SCD2 en `dim_provincia`**: guarda el tramo de renta (tercil Baja/Media/Alta) de cada año, con `valido_desde`, `valido_hasta` (`9999-12-31` para la versión vigente) y `es_actual`.
- **Idempotencia**: repetir la carga produce 0 inserciones y 0 actualizaciones; modificar una fila produce exactamente 1 actualización.
- **Datos personales**: la referencia catastral solo se guarda como hash SHA-256; no se guardan direcciones ni coordenadas en gold.
- **Sin imputación**: los valores ausentes se conservan y los registros no válidos van a cuarentena con su motivo.

## Cómo ejecutar

### Opción A · Job de Databricks (recomendado)

El Job `ETL_Proyecto_Vivienda` [CONFIRMAR nombre] ejecuta siete tareas en serie, todas con cómputo **serverless**, cada una dependiente de la anterior (*Run if: All succeeded*):

`extraccion_bronze` → `perfilado_datos` → `transformacion_silver` → `metricas_calidad` → `modelado_gold` → `calidad_gold` → `consultas_negocio`

Parámetros del Job:

| Parámetro | Valor |
|---|---|
| `catalog` | `workspace` |
| `schema` | `proyecto_vivienda` |
| `fecha_proceso` | `2026-12-31` (en `modelado_gold` no se usa una fecha posterior al último día con datos de Silver) |
| `run_id` | `{{job.run_id}}` |

La definición exportada del Job está en `jobs/` [CONFIRMAR ruta y nombre del fichero YAML/JSON], junto con las capturas del grafo de tareas y de una ejecución correcta (21/12/2026) en `docs/` [CONFIRMAR].

### Opción B · Ejecución manual

1. Clonar el repositorio en Databricks (Repos).
2. Ejecutar `00_config`: crea el esquema `workspace.proyecto_vivienda` y el volumen `raw` con sus carpetas. Sus widgets tienen valores por defecto; si `fecha_proceso` queda vacío se usa la fecha de hoy.
3. Subir manualmente al volumen:
   - `/Volumes/workspace/proyecto_vivienda/raw/vivienda/precio_vivienda.csv`
   - `/Volumes/workspace/proyecto_vivienda/raw/certificados/certificados-de-eficiencia-energetica.csv`
   - `/Volumes/workspace/proyecto_vivienda/raw/renta/renta_ine_fallback.json` (de `muestras/`, una sola vez; solo se usa si falla la API)
4. Ejecutar los notebooks en orden: `01 → 02 → 03 → 04 → 05 → 06 → 07`. Cada uno lanza `00_config` con `%run`.

## Idempotencia y reproducibilidad

- **Bronze y Silver**: sobrescritura completa (*overwrite*); se pueden repetir sin duplicar datos.
- **Gold**: carga incremental con `MERGE`; repetir la carga no duplica ni modifica filas.
- **Atención**: la regla de cuarentena de certificados con fecha de inscripción futura usa `current_date()` en `03_transformacion_silver`, así que el número de certificados que llegan a Silver y Gold puede variar entre ejecuciones hechas en días distintos.

## Parámetros de extracción (`00_config`)

| Parámetro | Valor |
|---|---|
| `CATALOG` / `SCHEMA` / `VOLUME` | `workspace` / `proyecto_vivienda` / `raw` (por defecto; sobrescribibles con los widgets `catalog` y `schema`) |
| `YEAR_START` / `YEAR_END` | 2015 / 2024 (periodo pedido a la API del INE) |
| `API_TIMEOUT` | 30 s |
| `API_MAX_RETRIES` | 3 reintentos (4 intentos en total) |
| `API_BACKOFF` | 2 (espera exponencial: 2, 4, 8 s) |

Si la API falla, se usa el fallback y `ORIGEN_RENTA` queda como `fallback` (si no, `api`).

## Limitaciones

- Los certificados de eficiencia energética solo cubren Castilla y León (9 provincias), por lo que la pregunta 4 se limita a esas provincias.
- Las relaciones observadas son asociaciones, no causalidad.
- El indicador de esfuerzo de compra es teórico: precio medio de la vivienda libre × 80 m² ÷ renta neta anual por persona; no incluye hipoteca ni gastos.

## Entregas y uso de IA

- Trabajo 1: memoria y notebooks `00`–`04`.
- Trabajo 2: modelo gold, Job, diagrama de arquitectura, cinco consultas SQL y memoria; entregado con la etiqueta `entregat2`.
- La declaración de uso de herramientas de IA (Claude y ChatGPT) está en el apartado 13 de la memoria.
