# Retail ELT con Polars, DuckDB y Power BI

Solución profesional de ELT comercial que procesa ventas de referencia, transforma CSV con Polars en modo *streaming*, publica Parquet ZSTD, construye un esquema estrella en DuckDB y entrega un dataset listo para Power BI con controles de calidad y benchmark trazable.

> La fuente de referencia no contiene ventas, clientes ni rendimiento de una organización real. Está diseñada para validar el pipeline completo sin exponer información confidencial.

**Portafolio interactivo:** https://htroya.github.io/telecom-customer-360/

![Vista ejecutiva equivalente](docs/results/dashboard_preview.svg)

## Resumen ejecutivo

El flujo separa capas raw, curated y serving. Valida siete reglas en Polars, replica siete controles en SQL, modela fecha/cliente/producto/canal, crea marts diarios y por producto, y exporta una tabla desnormalizada para consumo BI. El benchmark registra alcance, versión de Python y plataforma para evitar comparaciones sin contexto.

**English summary:** Reproducible retail ELT pipeline using Polars streaming, Parquet and DuckDB to build a tested star schema, BI-ready exports, DAX measures, data-quality checks and an environment-aware benchmark.

## Problema

La consolidación manual de archivos retrasa KPI de ingreso, margen, clientes, productos y canales, y dificulta evidenciar linaje, reglas de rechazo y consistencia entre el cálculo técnico y el dashboard.

## Solución y arquitectura

```text
CSV de referencia → Polars Lazy/Streaming → Parquet ZSTD → DuckDB estrella
      │                   │                    │              │
 reproducible       calidad temprana      capa curada    marts + CSV BI
```

El [modelo dimensional](docs/model.md) define el grano de una fila por pedido-producto y evita mezclar medidas de diferentes procesos.

## Tecnologías

Python 3.11+, Polars, DuckDB, Parquet, SQL, Pytest, DAX, Power BI y GitHub Actions.

## Modelo de datos

`fact_sales` se relaciona con `dim_date`, `dim_customer`, `dim_product` y `dim_channel`. `mart_daily_sales`, `mart_product_performance` y `mart_power_bi_sales` sirven casos de tendencia, rentabilidad y visualización. Consulta el [catálogo KPI](docs/kpi_catalog.md) y [consultas SQL](sql/analysis_queries.sql).

## Ejecución

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python -m src.pipeline --rows 10000
```

Salidas:

- `data/raw/sales.csv` y `data/curated/sales.parquet`.
- `data/analytics.duckdb`.
- `data/exports/power_bi_sales.csv`.
- `docs/results/benchmark.json` y `docs/results/dashboard_preview.svg`.

## Pruebas y calidad

```powershell
.venv\Scripts\python -m pytest -q
```

Las pruebas verifican determinismo, validación de parámetros, detección de duplicados, esquema estrella, integridad referencial, reconciliación de margen, exportación BI y contrato del benchmark.

## Resultados verificables

El archivo [benchmark.json](docs/results/benchmark.json) corresponde a una ejecución local completa sobre 10.000 filas. Es una observación de un solo entorno, no una comparación con otras herramientas ni un SLA. Puede regenerarse con el comando anterior.

## Power BI

La [especificación del dashboard](powerbi/dashboard_spec.md) describe páginas, modelo y validaciones. Las [medidas DAX](powerbi/measures.dax) están versionadas como código revisable. El PBIX se administra fuera del repositorio para evitar un binario opaco y mantener trazables las decisiones del modelo.

## Decisiones técnicas

- `scan_csv` y colección *streaming* reducen materialización temprana.
- Parquet ZSTD actúa como contrato curado columnar.
- DuckDB mantiene lógica dimensional y controles cerca del dato.
- El CSV desnormalizado simplifica una evaluación rápida; el esquema estrella sigue siendo el destino recomendado.
- El benchmark cubre generación, transformación, marts y exportación para hacer explícito su alcance.

## Limitaciones

- Fuente sintética sin devoluciones, descuentos, impuestos, inventario ni múltiples monedas.
- Datos en un solo proceso; no hay orquestador, CDC, catálogo empresarial ni almacenamiento remoto.
- Benchmark de una ejecución local, sensible a hardware, caché y carga del equipo.
- Sin Power BI Service, gateway, RLS, refresh incremental ni PBIX versionado.

## Próximos pasos

1. Añadir contratos de esquema, cuarentena y métricas por lote.
2. Incorporar promociones, tiendas, geografía, devoluciones e inventario.
3. Comparar escenarios con repeticiones, percentiles y archivos de distintos tamaños.
4. Automatizar publicación, refresh y validación de KPI en Power BI Service.

## Capturas

La imagen superior se genera automáticamente desde `mart_product_performance` y permite revisar los resultados sin depender de un archivo binario.

## Licencia

[MIT](LICENSE). Datos de referencia destinados a validación segura y reproducible del pipeline.
