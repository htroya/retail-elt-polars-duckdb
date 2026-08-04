# Dashboard ejecutivo de ventas

## Página 1 — Resumen

- Tarjetas: Ingreso, Margen, Tasa de margen, Pedidos, Clientes y Ticket promedio.
- Línea: ingreso y margen por fecha.
- Barras: ingreso y tasa de margen por producto.
- Segmentadores: fecha, producto y canal.
- Etiqueta permanente: datos sintéticos.

## Página 2 — Producto y canal

- Matriz producto × canal con ingreso, margen, unidades y pedidos.
- Dispersión ingreso vs. tasa de margen; tamaño por unidades.
- Tabla de detalle con formato condicional accesible.

## Página 3 — Calidad y actualización

- Estado de los controles de `data_quality_results`.
- Filas de entrada, salida y rechazo del último lote.
- Alcance y entorno del benchmark; no presentar filas/segundo como SLA.

## Modelo y validación

Relacionar dimensiones 1:* hacia `fact_sales`, con filtro unidireccional. Marcar `dim_date` como tabla de fechas. Comparar totales de ingreso, costo y margen con DuckDB; validar que la suma de márgenes por producto coincide con el total. La creación del PBIX, RLS, refresh y publicación son pasos manuales pendientes.
