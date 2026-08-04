# Modelo dimensional

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_SALES : date_key
    DIM_CUSTOMER ||--o{ FACT_SALES : customer_id
    DIM_PRODUCT ||--o{ FACT_SALES : product_key
    DIM_CHANNEL ||--o{ FACT_SALES : channel_key

    FACT_SALES {
      bigint order_id PK
      date date_key FK
      string customer_id FK
      int product_key FK
      int channel_key FK
      int quantity
      double unit_price
      double unit_cost
      double revenue
      double cost
      double margin
    }
```

El grano es una línea sintética de pedido (un producto por `order_id` en la fuente actual). Si una fuente real permite varios productos por pedido, se debe introducir `order_line_id` como clave y definir `orders` con `DISTINCTCOUNT(order_id)`.

## Capas

- **Raw:** CSV sin mutación para trazabilidad local.
- **Curated:** tipos, reglas básicas, medidas derivadas y Parquet ZSTD.
- **Serving:** dimensiones, hecho, controles y marts en DuckDB.
- **BI:** exportación plana para evaluación rápida y especificación de modelo estrella para producción.
