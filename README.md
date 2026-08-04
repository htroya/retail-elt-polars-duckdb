# Integración comercial con Polars, DuckDB y Power BI

Plataforma ELT para consolidar pedidos, devoluciones, promociones, inventario y tipos de cambio. El flujo procesa archivos con Polars, publica Parquet comprimido, mantiene hechos separados en DuckDB y entrega marts de economía unitaria, valor de cliente, salud de inventario y efectividad promocional para Power BI.

> **Tratamiento de datos:** las fuentes incluidas son deterministas y no contienen ventas, clientes ni indicadores confidenciales. Permiten ejecutar las reglas, conciliaciones y pruebas sin exponer información de una organización.

**Sitio del portafolio:** https://htroya.github.io/telecom-customer-360/

![Vista comercial construida desde los resultados](docs/results/dashboard_preview.svg)

## Qué resuelve

Los reportes comerciales pierden confiabilidad cuando pedidos, devoluciones, promociones, existencias y monedas se agregan antes de definir su grano. El margen puede duplicarse, las devoluciones quedan atribuidas al período equivocado y el inventario deja de reflejar la fecha observada.

La solución conserva cada proceso en su propio hecho, transforma los importes a una moneda común por línea, aísla registros inválidos y publica agregados cuyos totales pueden contrastarse con las fuentes recibidas.

## Capacidades implementadas

| Capacidad | Implementación | Evidencia en el repositorio |
|---|---|---|
| Ingesta columnar | Lectura diferida con Polars y publicación Parquet ZSTD | [`src/pipeline.py`](src/pipeline.py) |
| Modelo comercial | Dimensiones de fecha, cliente, producto y canal; hecho de ventas | [`sql/marts.sql`](sql/marts.sql) y [`docs/model.md`](docs/model.md) |
| Cinco fuentes relacionadas | Pedidos, devoluciones, promociones, inventario y tipos de cambio | [`src/retail_platform.py`](src/retail_platform.py) |
| Moneda común | Conversión a USD por fecha y moneda antes de agregar | controles de tipo de cambio y `fact_order_line` |
| Economía unitaria | ingreso bruto, descuento, ingreso neto, costo y margen | `mart_unit_economics` |
| Valor de cliente | recencia, frecuencia, valor monetario y margen | `mart_customer_value` |
| Salud de inventario | cobertura, punto de reposición y riesgo de quiebre | `mart_inventory_health` |
| Promociones | inversión, ingreso y margen atribuibles por promoción | `mart_promotion_effectiveness` |
| Gobierno de carga | huella SHA-256, libro de lotes, manifiesto y cuarentena | `load_ledger`, `run_manifest.json`, `quarantine_order_line` |
| Consumo BI | tablas de servicio, medidas DAX y consultas de contraste | [`powerbi/`](powerbi) y [`sql/analysis_queries.sql`](sql/analysis_queries.sql) |

## Arquitectura

```text
Pedidos   Devoluciones   Promociones   Inventario   Tipo de cambio
   │            │              │            │              │
   └────────────┴──────────────┴────────────┴──────────────┘
                                │
                                ▼
              Polars: esquema, dominios y calidad temprana
                                │
                 ┌──────────────┴──────────────┐
                 ▼                             ▼
        registros aceptados              cuarentena
                 │
                 ▼
      Parquet ZSTD + DuckDB / modelo dimensional
                 │
      ┌──────────┼────────────┬───────────────┐
      ▼          ▼            ▼               ▼
 economía     valor de     inventario     promociones
 unitaria      cliente
      └──────────┴────────────┴───────────────┘
                                │
                                ▼
                   CSV · SQL · Power BI · DAX
```

La [arquitectura comercial](docs/architecture_extended.md) muestra las capas, los granos y la trazabilidad entre fuentes y marts.

## Modelo y granos

Cada tabla conserva el evento que representa:

| Objeto | Grano | Medidas o atributos principales |
|---|---|---|
| `fact_sales` | una línea de pedido-producto | unidades, ingreso, costo y margen |
| `fact_order_line` | una línea de pedido aceptada | moneda, promoción, descuento y valores en USD |
| `fact_return` | una devolución de una línea | motivo, monto y días hasta devolución |
| `fact_inventory_snapshot` | producto, almacén y fecha | existencias, demanda y reposición |
| `mart_daily_sales` | fecha | ventas, clientes, ingreso y margen |
| `mart_product_performance` | producto | unidades, ingreso, costo y margen |
| `mart_unit_economics` | mes, producto, canal y país | ingreso bruto/neto, descuento, costo y margen |
| `mart_customer_value` | cliente | RFM, ingreso y margen acumulado |
| `mart_inventory_health` | producto y almacén en el corte | cobertura y riesgo de quiebre |
| `mart_promotion_effectiveness` | promoción | inversión, ingreso y margen |

Separar ventas, devoluciones e inventario impide sumar saldos con movimientos o multiplicar valores al unir procesos de distinta cardinalidad.

## Flujo de procesamiento

1. Lee los archivos con tipos explícitos y columnas obligatorias.
2. Evalúa claves, dominios, cantidades, precios, costos, fechas y monedas.
3. Envía las líneas que incumplen reglas a `quarantine_order_line` con su motivo.
4. Calcula importes en moneda de origen y USD antes de cualquier agregación.
5. Publica la capa curada en Parquet ZSTD.
6. Materializa dimensiones, hechos y marts dentro de DuckDB.
7. Concilia filas, ventas, devoluciones y margen entre detalle y agregados.
8. Registra el lote y escribe un manifiesto con huella, conteos y controles.
9. Exporta tablas de consumo y actualiza la vista de resultados.

Un `run_id` repetido con la misma huella se omite. Si el contenido cambia, la carga falla y conserva el lote anterior.

## Reglas de calidad

Los controles cubren, entre otros casos:

- identificadores de pedido y producto faltantes o duplicados;
- cantidades no positivas, costos negativos o precios incompatibles;
- monedas sin tipo de cambio para la fecha correspondiente;
- promociones inexistentes o fuera de su vigencia;
- devoluciones sin línea de pedido relacionada;
- inventario con cantidades o puntos de reposición inválidos;
- claves huérfanas en el esquema estrella;
- diferencias de ingreso, costo o margen entre detalle y mart;
- reutilización de lote con contenido diferente.

La primera ruta de [`src/pipeline.py`](src/pipeline.py) ejecuta siete reglas con Polars y replica siete verificaciones en SQL. La ruta ampliada de [`src/retail_platform.py`](src/retail_platform.py) conserva rechazos, libro de carga y manifiesto operativo.

## Ejecución local

Requiere Python 3.11 o posterior.

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python -m src.pipeline --rows 10000
```

Para separar las rutas de salida:

```powershell
.venv\Scripts\python -m src.pipeline `
  --output data `
  --rows 10000 `
  --benchmark docs/results/benchmark.json
```

La construcción comercial ampliada está expuesta como función para integrarla en un orquestador:

```python
from pathlib import Path

from src.retail_platform import build_retail_platform, generate_retail_bundle

bundle = generate_retail_bundle(rows=10_000, seed=42)
result = build_retail_platform(
    database=Path("data/retail.duckdb"),
    export_dir=Path("data/exports"),
    bundle=bundle,
    run_id="retail-2026-08-04",
)
print(result)
```

## Salidas

| Salida | Contenido |
|---|---|
| `data/raw/sales.csv` | entrada controlada del flujo base |
| `data/curated/sales.parquet` | capa columnar comprimida |
| `data/analytics.duckdb` | dimensiones, hechos, marts y calidad |
| `data/exports/power_bi_sales.csv` | tabla de consumo para Power BI |
| `unit_economics.csv` | desempeño por período, producto, canal y país |
| `customer_value.csv` | indicadores RFM e importe por cliente |
| `inventory_health.csv` | cobertura y reposición por almacén |
| `promotion_effectiveness.csv` | resultados por promoción |
| `run_manifest.json` | identidad, huella y conteos del lote |
| [`docs/results/benchmark.json`](docs/results/benchmark.json) | duración y contexto técnico de una ejecución |

El benchmark informa alcance, versión de Python y plataforma. No se usa como SLA ni como comparación entre motores.

## Power BI

La capa de consumo se encuentra documentada en archivos revisables:

- [`powerbi/dashboard_spec.md`](powerbi/dashboard_spec.md): páginas, relaciones, filtros y validaciones;
- [`powerbi/measures.dax`](powerbi/measures.dax): ventas, margen, precio, clientes y variaciones;
- [`docs/kpi_catalog.md`](docs/kpi_catalog.md): significado, fórmula y grano de cada KPI;
- [`sql/analysis_queries.sql`](sql/analysis_queries.sql): consultas para contrastar cifras del tablero.

El PBIX se administra fuera del repositorio. Antes de publicar el modelo semántico deben configurarse actualización incremental, RLS, gateway, credenciales y responsables de los indicadores.

## Pruebas y CI

```powershell
.venv\Scripts\python -m pytest -q
```

Las pruebas automatizadas verifican:

- determinismo por semilla y validación de parámetros;
- detección de duplicados y filas incompatibles;
- generación de Parquet, DuckDB, CSV y benchmark;
- claves e integridad referencial del modelo;
- conciliación de ingreso, costo, margen y cantidad;
- tratamiento de monedas, promociones, devoluciones e inventario;
- cuarentena y detalle del motivo de rechazo;
- idempotencia de lote y protección ante cambio de huella;
- presencia y estructura de los cinco artefactos de consumo.

GitHub Actions ejecuta la suite ante cambios en la rama o en una solicitud de integración.

## Operación y diagnóstico

| Situación | Señal | Respuesta prevista |
|---|---|---|
| archivo con esquema incompleto | validación de columnas fallida | detener la fuente afectada |
| moneda sin tasa | control de tipo de cambio | completar la tabla de tasas antes de calcular USD |
| línea inválida | entrada en cuarentena | revisar motivo y corregir en origen |
| lote reenviado | huella ya registrada | omitir escritura duplicada |
| `run_id` con otro contenido | conflicto de huella | detener y asignar identidad correcta |
| margen no conciliado | control económico fallido | revisar unidades, descuentos, costos y devoluciones |
| riesgo de quiebre | cobertura menor al umbral | revisar reposición con inventario y demanda vigentes |

## Decisiones de diseño

- Polars `scan_csv` y la ejecución *streaming* reducen la materialización temprana.
- Parquet ZSTD establece una frontera columnar entre transformación y servicio.
- DuckDB mantiene el modelo dimensional y las conciliaciones cerca del dato.
- La conversión de moneda se realiza por línea para no aplicar una tasa promedio a transacciones históricas.
- Las devoluciones permanecen separadas de las ventas para conservar fecha, motivo y cardinalidad.
- La cuarentena preserva el registro rechazado y evita que contamine los agregados.
- El libro de carga y el manifiesto hacen verificable qué contenido produjo cada salida.

## Estructura del repositorio

```text
src/pipeline.py              flujo columnar y esquema estrella base
src/retail_platform.py       fuentes relacionadas, gobierno y marts ampliados
sql/                         modelo dimensional y consultas analíticas
powerbi/                     contrato de tablero y medidas DAX
docs/                        arquitectura, modelo y catálogo KPI
docs/results/                benchmark y vista de resultados
tests/                       calidad, conciliación, idempotencia y artefactos
.github/workflows/           verificación continua
```

## Alcance y evolución

Las fuentes incluidas simplifican impuestos, conciliación bancaria, logística, zonas horarias y atribución multicanal. Para conectar sistemas corporativos deben acordarse los identificadores maestros, ventanas de cierre, tasas oficiales, tratamiento de hechos tardíos y propietarios de cada fuente.

Las ampliaciones previstas son:

1. incorporar captura de cambios y marcas de agua independientes por origen;
2. añadir impuestos, flete y costo de preparación a la economía unitaria;
3. integrar pronóstico de demanda con bandas de incertidumbre;
4. establecer contratos de frescura y alertas de conciliación por dominio;
5. publicar el modelo semántico con RLS y actualización incremental gobernada.

## Licencia

Código disponible bajo [MIT](LICENSE). Las fuentes incluidas se usan para validación segura sin exposición de información confidencial.
