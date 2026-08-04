# Catálogo de KPI

| KPI | Fórmula | Grano/filtros | Nota de gobierno |
|---|---|---|---|
| Ingreso | `SUM(revenue)` | Fecha, producto, canal | Antes de impuestos/descuentos en la fuente sintética. |
| Costo | `SUM(cost)` | Fecha, producto, canal | Costo unitario sintético. |
| Margen | Ingreso − Costo | Mismos filtros | Se reconcilia por fila y agregado. |
| Tasa de margen | Margen / Ingreso | Mismos filtros | Usar `DIVIDE` ante denominador cero. |
| Pedidos | `DISTINCTCOUNT(order_id)` | Fecha y dimensiones | La fuente actual tiene una línea por pedido. |
| Clientes | `DISTINCTCOUNT(customer_id)` | Fecha y dimensiones | Identificadores sintéticos. |
| Ticket promedio | Ingreso / Pedidos | Fecha y dimensiones | No incluye devoluciones. |
| Unidades | `SUM(quantity)` | Fecha, producto, canal | Solo cantidades positivas aceptadas. |

Ninguna definición debe trasladarse a producción sin validación financiera y comercial.
