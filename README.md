# ELT comercial de alto rendimiento con Polars y DuckDB

## Problema presentado

La empresa consolidaba archivos de ventas de forma manual y no podía actualizar con rapidez los KPI de ingresos, margen, clientes, productos y canales.

## Solución

El MVP implementa un flujo ELT reproducible: genera una fuente transaccional, procesa los datos con ejecución *streaming* de Polars, almacena una capa curada en Parquet y construye marts analíticos en DuckDB mediante SQL.

```text
CSV transaccional -> Polars Lazy/Streaming -> Parquet ZSTD -> DuckDB -> Marts SQL
```

## Tecnologías

Python, Polars, DuckDB, Parquet, SQL y Pytest.

## Ejecución

```bash
python -m venv .venv
.venv/Scripts/pip install -r requirements.txt
.venv/Scripts/python -m src.pipeline --rows 10000
.venv/Scripts/pytest -q
```

## Resultado y conclusión

El pipeline transforma 10.000 registros de demostración, valida calidad, evita filas inválidas y deja dos marts listos para consumo por herramientas de BI. La separación entre capas raw, curated y serving permite escalar el mismo patrón a fuentes reales.
