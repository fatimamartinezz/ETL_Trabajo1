# ETL_Trabajo1 · Pipeline de ingesta y calidad del dato

Trabajo 1 de ETL · Máster Universitario en Ciencia de Datos e IA (2026-27)
Fátima Martínez Luna · María Pérez García

## Dominio

Pipeline en Databricks que ingiere y depura tres fuentes abiertas para estudiar la accesibilidad a la vivienda en España: **precio de la vivienda**, **renta de los hogares** y **eficiencia energética** de los edificios. Periodo de análisis: 2015-2024 (Silver conserva todo el histórico).

## Fuentes y licencias

| Fuente | Formato | Licencia | Acceso |
|---|---|---|---|
| MIVAU · Valor tasado de la vivienda | CSV | CC BY 4.0 | [CSV](https://cdn.mivau.gob.es/portal-web-mivau/Datos_MIVAU/CSV/VDP006_01.csv) |
| INE · Renta media y mediana (tabla 53689) | API REST JSON | CC BY 4.0 | [API](https://servicios.ine.es/wstempus/jsCache/es/DATOS_TABLA/53689?tip=AM) |
| Junta de Castilla y León · Certificados de eficiencia energética | CSV | CC BY 4.0 | [Portal](https://analisis.datosabiertos.jcyl.es/explore/assets/certificados-de-eficiencia-energetica/view/) |

Los datos no se incluyen en el repositorio (ver `.gitignore`).

## Estructura

| Notebook | Contenido |
|---|---|
| `00_config.ipynb` | Catálogo, esquema, volumen, rutas y parámetros |
| `01_extraccion_bronze.ipynb` | Ingesta de las 3 fuentes → tablas `bronze_*` |
| `02_perfilado_datos.ipynb` | Perfilado y diagnóstico de calidad |
| `03_transformacion_silver.ipynb` | Limpieza, cuarentena, restricciones CHECK → tablas `silver_*` |
| `04_metricas_calidad.ipynb` | Métricas antes/después y comprobaciones automáticas |
| `muestras/` | Copia de respaldo de la respuesta de la API (`renta_ine_fallback.json`) |

## Cómo ejecutar

1. Clonar el repositorio en Databricks (Repos).
2. Ejecutar `00_config`: crea el esquema `workspace.proyecto_vivienda` y el volumen `raw` con sus carpetas.
3. Subir manualmente al volumen:
   - `/Volumes/workspace/proyecto_vivienda/raw/vivienda/precio_vivienda.csv`
   - `/Volumes/workspace/proyecto_vivienda/raw/certificados/certificados-de-eficiencia-energetica.csv`
   - `/Volumes/workspace/proyecto_vivienda/raw/renta/renta_ine_fallback.json` (de `muestras/`, una sola vez; solo se usa si falla la API)
4. Ejecutar los notebooks en orden: `01 → 02 → 03 → 04`. Cada uno lanza `00_config` con `%run`.

Las ejecuciones son idempotentes (overwrite), así que se pueden repetir sin duplicar datos.

## Parámetros (`00_config`)

| Parámetro | Valor |
|---|---|
| `CATALOG` / `SCHEMA` / `VOLUME` | `workspace` / `proyecto_vivienda` / `raw` |
| `YEAR_START` / `YEAR_END` | 2015 / 2024 (periodo pedido a la API del INE) |
| `API_TIMEOUT` | 30 s |
| `API_MAX_RETRIES` | 3 reintentos (4 intentos en total) |
| `API_BACKOFF` | 2 (espera exponencial: 2, 4, 8 s) |

Si la API falla, se usa el fallback y `ORIGEN_RENTA` queda como `fallback` (si no, `api`).
