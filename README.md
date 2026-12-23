# Pipeline Analítico de Ventas en AWS (`aws-analytics-pipeline`)

Lago de datos y flujo analítico *serverless* en AWS para el caso **Grupo 4 — Ferretería**: ingesta de `55,000` ventas sintéticas en Amazon S3, catalogación con AWS Glue Crawlers, transformación PySpark a **Parquet Snappy** en AWS Glue 6.0, orquestación con AWS Step Functions, consultas SQL en Amazon Athena y trazabilidad de ejecución en Amazon CloudWatch.

## Arquitectura

```mermaid
flowchart LR
    Gen["Generador local<br/>(generar_ventas_ferreteria.py · SEED=404)"] --> S3Raw["Amazon S3 (raw/)<br/>datalake-ferreteria-fabl-2026"]
    S3Raw --> CrawlRaw["Glue Crawler Raw<br/>(FABRI-VENTAS-CRAWLER-FERRETERIA)"]
    CrawlRaw --> Catalog["AWS Glue Data Catalog<br/>(fabri_technology_db)"]

    SFN["AWS Step Functions (Standard)<br/>FABRI-BIGDATA-ORQUESTACION-FERRETERIA<br/>Retry x2 · Catch -> Fail"] -->|"glue:startJobRun.sync"| GlueETL["AWS Glue 6.0 PySpark ETL<br/>(FABRI-VENTAS-ETL-FERRETERIA · 2 DPUs G.1X)"]
    S3Raw --> GlueETL
    GlueETL -->|"Parquet + Snappy"| S3Proc["Amazon S3 (processed/ventas_procesadas/)"]
    GlueETL -->|"REGISTROS_LEIDOS / ESCRITOS"| CW["Amazon CloudWatch Logs<br/>(/aws-glue/jobs/output)"]

    S3Proc --> CrawlProc["Glue Crawler Processed<br/>(FABRI-PROCESSED-CRAWLER-FERRETERIA)"]
    CrawlProc --> Catalog
    Catalog --> Athena["Amazon Athena (workgroup primary)<br/>5 consultas SQL -> s3://.../athena-results/"]
```

### Componentes reales en AWS

| Servicio AWS | Recurso configurado | Función |
| --- | --- | --- |
| **Amazon S3** | `datalake-ferreteria-fabl-2026` (`raw/`, `processed/`, `athena-results/`) | Almacenamiento desacoplado de datos crudos, Parquet procesado y resultados de Athena. |
| **AWS Glue Crawlers** | `FABRI-VENTAS-CRAWLER-FERRETERIA` y `FABRI-PROCESSED-CRAWLER-FERRETERIA` | Inferencia y registro de esquemas CSV (`raw`) y Parquet (`ventas_procesadas`) en `fabri_technology_db`. |
| **AWS Glue ETL** | `FABRI-VENTAS-ETL-FERRETERIA` (Glue 6.0, Python 3, Spark, 2× `G.1X` = 2 DPUs) | Conversión tipada (`bigint`, `date`, `int`, `double`) y validación de integridad hacia Parquet Snappy. |
| **AWS Step Functions** | `FABRI-BIGDATA-ORQUESTACION-FERRETERIA` (Standard) | Ejecución síncrona del job Glue con reintentos (`MaxAttempts: 2`, backoff exponencial) y manejo de errores (`Fail`). |
| **Amazon Athena** | Workgroup `primary` sobre `fabri_technology_db.ventas_procesadas` | Consultas analíticas *serverless* sobre almacenamiento columnar Parquet (`120.79 KB`–`182.90 KB` escaneados en agregaciones). |
| **Amazon CloudWatch** | `/aws-glue/jobs/output` | Registro de conteos (`REGISTROS_LEIDOS=55000; REGISTROS_INVALIDOS=0; REGISTROS_ESCRITOS=55000`) y métricas de ejecución. |

## Estructura del repositorio

```text
aws-analytics-pipeline/
├── scripts/
│   └── generar_ventas_ferreteria.py        # Generador determinista (SEED=404, 55,000 filas)
├── glue/
│   └── glue_ventas_ferreteria.py           # Job PySpark AWS Glue (CSV -> Parquet Snappy)
├── orchestration/
│   └── orquestacion_ferreteria.asl.json    # Definición ASL de Step Functions
├── sql/
│   └── athena_queries.sql                  # Las 5 consultas SQL ejecutadas en Athena
├── data/
│   └── sample_ventas_ferreteria.csv        # Muestra de 100 filas (+ encabezado UTF-8)
├── tests/
│   └── test_pipeline.py                    # Pruebas unitarias con unittest (librería estándar)
└── docs/screenshots/                       # 6 capturas curadas de evidencia en AWS
```

## Regeneración de datos y pruebas locales

El repositorio incluye una muestra ligera de 100 registros en [data/sample_ventas_ferreteria.csv](data/sample_ventas_ferreteria.csv) para mantener Git ligero. El dataset completo de `55,000` ventas (`2025-11-06` a `2026-11-05`) se regenera de forma determinista (`SEED = 404`) sin dependencias externas:

```powershell
python scripts/generar_ventas_ferreteria.py
```

*(El archivo completo `ventas_ferreteria.csv` está ignorado en [.gitignore](.gitignore) para evitar subir ~3.4 MB a Git).*

Ejecutar las pruebas unitarias (validan el generador de 55,000 filas, determinismo contra la muestra, el JSON ASL de Step Functions y las 5 consultas SQL):

```powershell
python -m unittest discover -s tests -v
```

Resultado verificado: `Ran 4 tests in 4.785s — OK`.

## Resultados de las 5 consultas en Amazon Athena

Consultas definidas en [sql/athena_queries.sql](sql/athena_queries.sql) y ejecutadas sobre `fabri_technology_db.ventas_procesadas` (dataset sintético de un año):

1. **Total de ventas (`COUNT(*)`):** `55,000` registros (0 inválidos; 100 % conservados tras el ETL).
2. **Top 5 productos con mayores ingresos** (suman `S/ 873,089.39`, equivalente al `54.61 %` del ingreso total):

| # | Producto | Ventas | Unidades | Ingresos (S/) |
| ---: | --- | ---: | ---: | ---: |
| 1 | Pintura latex blanca 1 gal | 3,425 | 8,512 | 194,866.25 |
| 2 | Taladro percutor 650 W | 1,412 | 2,131 | 189,979.57 |
| 3 | Cemento gris 50 kg | 5,545 | 19,259 | 188,703.63 |
| 4 | Varilla de fierro 12 mm | 4,121 | 14,458 | 180,663.37 |
| 5 | Pintura esmalte azul 1 gal | 1,701 | 4,327 | 118,876.57 |

3. **Producto con menor ingreso acumulado:** `Codo PVC 1/2 pulgada` (`2,672` ventas, `6,676` unidades, `S/ 8,017.98`).
4. **Mes con mayores ingresos:** `Diciembre 2025` (`2025-12`) con `S/ 166,510.76`.
5. **Ingreso total acumulado:** `S/ 1,598,722.53`.

### Métricas operativas observadas en AWS

- **Glue Crawler Raw:** `Completed` en `47 s`.
- **Glue ETL (`FABRI-VENTAS-ETL-FERRETERIA`):** `Succeeded` en `1 min 03 s` (primera corrida) y `1 min 06 s` (corrida orquestada; `0.036944 DPU hours` con `2 DPUs`).
- **Glue Crawler Processed:** `Completed` en `39 s`.
- **Step Functions (`ferreteria-2026-11-05`):** `Succeeded` en `1 min 48.671 s`.
- **Evolución recomendada:** particionar `processed/ventas_procesadas/` por `anio=YYYY/mes=MM/` para habilitar *partition pruning* en filtros temporales a medida que crezca el histórico.

## Auditoría de seguridad con `devsecops-repo-scanner`

Comando ejecutado sobre el repositorio montado en solo lectura usando [devsecops-repo-scanner](https://github.com/Fabri-art/devsecops-repo-scanner):

```powershell
docker run --rm -v "${PWD}:/scan:ro" devsecops-repo-scanner /scan --tools bandit,semgrep,trivy
```

| Severidad | Hallazgos |
| --- | ---: |
| `CRITICAL` | 0 |
| `HIGH` | 0 |
| `MEDIUM` | 0 |
| `LOW` | 1 |
| `INFO` | 0 |
| **Total** | **1** |

| Herramienta | Estado | Resultado |
| --- | --- | --- |
| `bandit` | `ok` | 1 hallazgo `LOW` (`B311` en `scripts/generar_ventas_ferreteria.py:44`: uso de `random.Random(SEED)`, esperado y benigno para datos sintéticos deterministas no criptográficos). |
| `trivy` | `ok` | 0 hallazgos de vulnerabilidades ni misconfiguraciones. |
| `semgrep` | `error` | Falló con código `2` porque la imagen actual del escáner define `SEMGREP_SEND_METRICS=off` junto a `--config auto` (*Cannot create auto config when metrics are off*). Por diseño *fail-closed* del escáner, el comando devolvió código de salida `2`. |

## Evidencias en `docs/screenshots/`

- [S3 — Bucket y prefijos (`raw/`, `processed/`, `athena-results/`)](docs/screenshots/01_bucket_prefijos.jpg)
- [AWS Glue — Job ETL en estado `Succeeded`](docs/screenshots/03_glue_job_succeeded.jpg)
- [Amazon Athena — Consulta Top 5 productos](docs/screenshots/04_athena_2_top5.jpg)
- [Amazon Athena — Consulta ingreso total](docs/screenshots/04_athena_5_total.jpg)
- [AWS Step Functions — Diagrama de estados ejecutado](docs/screenshots/05_step_functions_diagrama.jpg)
- [Amazon CloudWatch — Logs de 55,000 registros procesados](docs/screenshots/05_cloudwatch_55000.jpg)
