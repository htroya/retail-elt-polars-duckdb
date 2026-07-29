# Production-Style Retail ELT with Polars & DuckDB

Solución ELT incremental para consolidar ventas, controlar calidad, mantener una
capa curada idempotente y publicar un modelo dimensional con productos de datos
para análisis comercial.

## Capacidades

- Ingesta por lotes con identificación de archivo, lote y timestamp.
- Contrato de esquema, reglas de negocio y cuarentena de registros rechazados.
- Merge idempotente por `order_id` y escritura atómica de snapshot Parquet.
- Compresión ZSTD y separación `raw/curated/quarantine/serving`.
- Dimensiones de cliente, producto y canal; hecho de ventas con linaje.
- Marts diarios, producto, canal y valor de cliente.
- Auditoría de ejecución, métricas por lote y manifiesto JSON.
- Pruebas de idempotencia, calidad, cuarentena y reconciliación.

```mermaid
flowchart LR
    F[Archivos de ventas] --> C[Contrato]
    C -->|válidos| P[Polars]
    C -->|rechazados| Q[Cuarentena]
    P --> M[Merge idempotente]
    M --> Z[Parquet ZSTD]
    Z --> D[Modelo dimensional DuckDB]
    D --> BI[Marts BI]
    C --> A[Auditoría y manifiesto]
```

## Ejecución

```bash
python -m venv .venv
.venv/Scripts/pip install -r requirements.txt
.venv/Scripts/python -m src.pipeline --rows 10000 --batches 3
.venv/Scripts/pytest -q
```

Los datos son sintéticos. Para producción se debe conectar almacenamiento
administrado, catálogo, orquestador, secretos, alertas y SLA corporativos.
