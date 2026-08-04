# Arquitectura comercial extendida

```mermaid
flowchart TB
    subgraph Fuentes
      O[Pedidos y líneas]
      R[Devoluciones]
      I[Inventario semanal]
      P[Promociones]
      F[Tipos de cambio]
    end
    O --> Q[Contratos y controles]
    R --> Q
    I --> Q
    P --> Q
    F --> Q
    Q --> L[Registro idempotente y huella]
    Q --> X[Cuarentena]
    L --> S[(DuckDB dimensional)]
    S --> U[Economía unitaria]
    S --> V[RFM y valor del cliente]
    S --> W[Cobertura y riesgo de inventario]
    S --> E[Efectividad promocional]
    U --> B[Power BI]
    V --> B
    W --> B
    E --> B
```

La conversión monetaria se aplica a nivel de línea. El margen se calcula después del descuento y las devoluciones se mantienen como hecho separado para conservar el evento y su latencia. El registro de cargas impide repetir un lote y rechaza cambios silenciosos bajo el mismo identificador.

