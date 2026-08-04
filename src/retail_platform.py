from __future__ import annotations

import hashlib
import json
import random
from datetime import date, timedelta
from pathlib import Path

import duckdb
import polars as pl


def generate_retail_bundle(rows: int = 12_000, seed: int = 42) -> dict[str, pl.DataFrame]:
    """Genera pedidos, devoluciones, promociones, inventario y tipos de cambio."""
    if rows < 100:
        raise ValueError("rows debe ser al menos 100")
    rng = random.Random(seed)
    skus = ["FIBRA-500", "MOVIL-40", "TV-PREMIUM", "CLOUD-S", "SECURE-PLUS", "WIFI-MESH"]
    channels = ["digital", "tienda", "call_center", "partner"]
    countries = [("EC", "USD"), ("CO", "COP"), ("PE", "PEN")]
    promotions = pl.DataFrame(
        {
            "promotion_id": ["NONE", "WELCOME10", "BUNDLE15", "LOYALTY08"],
            "promotion_name": ["Sin promoción", "Bienvenida", "Paquete", "Fidelidad"],
            "discount_rate": [0.0, 0.10, 0.15, 0.08],
        }
    )
    fx_rates = pl.DataFrame(
        {
            "currency": ["USD", "COP", "PEN"],
            "rate_to_usd": [1.0, 0.00025, 0.27],
        }
    )

    order_rows: list[dict] = []
    start = date(2025, 1, 1)
    promo_ids = promotions["promotion_id"].to_list()
    for line_id in range(1, rows + 1):
        country, currency = countries[(line_id * 5) % len(countries)]
        sku_index = line_id % len(skus)
        base_usd = 22.0 + sku_index * 17.5
        rate = {"USD": 1.0, "COP": 0.00025, "PEN": 0.27}[currency]
        unit_price = round(base_usd / rate, 2)
        unit_cost = round(unit_price * (0.42 + (line_id % 9) / 100), 2)
        order_rows.append(
            {
                "order_line_id": line_id,
                "order_id": 1 + (line_id - 1) // 2,
                "order_date": start + timedelta(days=(line_id * 13) % 540),
                "customer_id": f"C{((line_id * 37) % 4_500) + 1:05d}",
                "product_sku": skus[sku_index],
                "channel": channels[(line_id * 7) % len(channels)],
                "country": country,
                "currency": currency,
                "quantity": 1 + line_id % 4,
                "unit_price": unit_price,
                "unit_cost": unit_cost,
                "promotion_id": promo_ids[(line_id + int(rng.random() * 10)) % len(promo_ids)],
            }
        )
    orders = pl.DataFrame(order_rows)

    returns = orders.filter(pl.col("order_line_id") % 17 == 0).select(
        pl.col("order_line_id"),
        (pl.col("order_date") + pl.duration(days=3 + (pl.col("order_line_id") % 19))).alias(
            "return_date"
        ),
        pl.lit(1).alias("returned_quantity"),
        pl.when(pl.col("order_line_id") % 2 == 0)
        .then(pl.lit("cancelación"))
        .otherwise(pl.lit("calidad"))
        .alias("return_reason"),
    )

    inventory_rows: list[dict] = []
    for day_offset in range(0, 540, 7):
        for warehouse in ["UIO", "GYE", "CUE"]:
            for sku_index, sku in enumerate(skus):
                inventory_rows.append(
                    {
                        "snapshot_date": start + timedelta(days=day_offset),
                        "warehouse": warehouse,
                        "product_sku": sku,
                        "on_hand_units": 35 + (day_offset * 3 + sku_index * 17 + len(warehouse)) % 260,
                        "reorder_point": 45 + sku_index * 8,
                        "lead_time_days": 3 + sku_index,
                    }
                )
    inventory = pl.DataFrame(inventory_rows)
    return {
        "orders": orders,
        "returns": returns,
        "promotions": promotions,
        "inventory": inventory,
        "fx_rates": fx_rates,
    }


def evaluate_bundle_quality(bundle: dict[str, pl.DataFrame]) -> dict[str, bool]:
    orders = bundle["orders"]
    returns = bundle["returns"]
    return {
        "order_line_unique": orders["order_line_id"].n_unique() == orders.height,
        "positive_quantity": orders.filter(pl.col("quantity") <= 0).is_empty(),
        "valid_economics": orders.filter(
            (pl.col("unit_price") < 0) | (pl.col("unit_cost") < 0)
        ).is_empty(),
        "return_keys_resolve": returns.join(
            orders.select("order_line_id"), on="order_line_id", how="anti"
        ).is_empty(),
        "promotion_keys_resolve": orders.join(
            bundle["promotions"].select("promotion_id"), on="promotion_id", how="anti"
        ).is_empty(),
        "currencies_resolve": orders.join(
            bundle["fx_rates"].select("currency"), on="currency", how="anti"
        ).is_empty(),
        "inventory_non_negative": bundle["inventory"].filter(
            pl.col("on_hand_units") < 0
        ).is_empty(),
    }


def build_retail_platform(
    database: Path,
    export_dir: Path,
    bundle: dict[str, pl.DataFrame],
    run_id: str,
) -> dict[str, int | bool | str]:
    checks = evaluate_bundle_quality(bundle)
    failed = [name for name, passed in checks.items() if not passed]
    if failed:
        raise ValueError(f"Controles del lote fallidos: {', '.join(failed)}")
    database.parent.mkdir(parents=True, exist_ok=True)
    export_dir.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256(
        "".join(bundle[name].write_csv() for name in sorted(bundle)).encode("utf-8")
    ).hexdigest()

    with duckdb.connect(str(database)) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS load_ledger(
                run_id VARCHAR PRIMARY KEY,
                content_hash VARCHAR NOT NULL,
                loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                order_rows BIGINT NOT NULL
            )
            """
        )
        existing = connection.execute(
            "SELECT content_hash FROM load_ledger WHERE run_id = ?", [run_id]
        ).fetchone()
        if existing:
            if existing[0] != digest:
                raise ValueError("run_id reutilizado con otra huella")
            return {"run_id": run_id, "skipped": True, "quality_checks": len(checks)}

        for name, frame in bundle.items():
            connection.register(f"{name}_input", frame.to_arrow())
            connection.execute(f"CREATE OR REPLACE TABLE raw_{name} AS SELECT * FROM {name}_input")
        connection.execute(
            "INSERT INTO load_ledger(run_id, content_hash, order_rows) VALUES (?, ?, ?)",
            [run_id, digest, bundle["orders"].height],
        )
        connection.execute(
            """
            CREATE OR REPLACE TABLE quarantine_order_line AS
            SELECT *,
                   CASE
                       WHEN quantity <= 0 THEN 'quantity_non_positive'
                       WHEN unit_price < 0 OR unit_cost < 0 THEN 'invalid_amount'
                       ELSE 'unclassified'
                   END AS rejection_reason
            FROM raw_orders
            WHERE quantity <= 0 OR unit_price < 0 OR unit_cost < 0
            """
        )
        connection.execute(
            """
            CREATE OR REPLACE TABLE fact_order_line AS
            SELECT o.*,
                   p.discount_rate,
                   f.rate_to_usd,
                   ROUND(o.quantity * o.unit_price * f.rate_to_usd, 2) AS gross_revenue_usd,
                   ROUND(o.quantity * o.unit_price * p.discount_rate * f.rate_to_usd, 2)
                       AS discount_usd,
                   ROUND(o.quantity * o.unit_price * (1 - p.discount_rate) * f.rate_to_usd, 2)
                       AS net_revenue_usd,
                   ROUND(o.quantity * o.unit_cost * f.rate_to_usd, 2) AS cogs_usd,
                   ROUND(o.quantity * (o.unit_price * (1 - p.discount_rate) - o.unit_cost)
                       * f.rate_to_usd, 2) AS contribution_margin_usd
            FROM raw_orders o
            JOIN raw_promotions p USING (promotion_id)
            JOIN raw_fx_rates f USING (currency)
            WHERE o.quantity > 0 AND o.unit_price >= 0 AND o.unit_cost >= 0
            """
        )
        connection.execute(
            """
            CREATE OR REPLACE TABLE fact_return AS
            SELECT r.*, o.customer_id, o.product_sku, o.channel,
                   ROUND(r.returned_quantity * o.unit_price * (1 - p.discount_rate)
                       * f.rate_to_usd, 2) AS returned_revenue_usd,
                   DATE_DIFF('day', o.order_date, r.return_date) AS days_to_return
            FROM raw_returns r
            JOIN raw_orders o USING (order_line_id)
            JOIN raw_promotions p USING (promotion_id)
            JOIN raw_fx_rates f USING (currency)
            """
        )
        connection.execute(
            "CREATE OR REPLACE TABLE fact_inventory_snapshot AS SELECT * FROM raw_inventory"
        )
        connection.execute(
            """
            CREATE OR REPLACE TABLE mart_unit_economics AS
            WITH returns AS (
                SELECT order_line_id, SUM(returned_revenue_usd) AS returned_revenue_usd
                FROM fact_return GROUP BY 1
            )
            SELECT DATE_TRUNC('month', order_date)::DATE AS month,
                   product_sku, channel, country,
                   COUNT(DISTINCT order_id) AS orders,
                   SUM(quantity) AS units,
                   ROUND(SUM(net_revenue_usd), 2) AS net_revenue_usd,
                   ROUND(SUM(cogs_usd), 2) AS cogs_usd,
                   ROUND(SUM(contribution_margin_usd), 2) AS contribution_margin_usd,
                   ROUND(SUM(COALESCE(r.returned_revenue_usd, 0)), 2) AS returned_revenue_usd,
                   ROUND((SUM(contribution_margin_usd) - SUM(COALESCE(r.returned_revenue_usd, 0)))
                       / NULLIF(SUM(net_revenue_usd), 0), 4) AS adjusted_margin_rate
            FROM fact_order_line o
            LEFT JOIN returns r USING (order_line_id)
            GROUP BY 1, 2, 3, 4
            """
        )
        connection.execute(
            """
            CREATE OR REPLACE TABLE mart_customer_value AS
            WITH customer AS (
                SELECT customer_id,
                       DATE_DIFF('day', MAX(order_date), MAX(MAX(order_date)) OVER ()) AS recency_days,
                       COUNT(DISTINCT order_id) AS frequency,
                       SUM(net_revenue_usd) AS monetary_value,
                       SUM(contribution_margin_usd) AS contribution_margin
                FROM fact_order_line GROUP BY 1
            )
            SELECT *,
                   NTILE(5) OVER (ORDER BY recency_days DESC) AS recency_score,
                   NTILE(5) OVER (ORDER BY frequency) AS frequency_score,
                   NTILE(5) OVER (ORDER BY monetary_value) AS monetary_score
            FROM customer
            """
        )
        connection.execute(
            """
            CREATE OR REPLACE TABLE mart_inventory_health AS
            WITH demand AS (
                SELECT product_sku, SUM(quantity) / 540.0 AS average_daily_units
                FROM fact_order_line GROUP BY 1
            ), latest AS (
                SELECT * FROM fact_inventory_snapshot
                QUALIFY snapshot_date = MAX(snapshot_date) OVER ()
            )
            SELECT l.*, d.average_daily_units,
                   ROUND(l.on_hand_units / NULLIF(d.average_daily_units, 0), 2) AS days_of_cover,
                   l.on_hand_units <= l.reorder_point AS reorder_required,
                   l.on_hand_units < d.average_daily_units * l.lead_time_days AS stockout_risk
            FROM latest l JOIN demand d USING (product_sku)
            """
        )
        connection.execute(
            """
            CREATE OR REPLACE TABLE mart_promotion_effectiveness AS
            SELECT promotion_id,
                   COUNT(DISTINCT order_id) AS orders,
                   ROUND(SUM(discount_usd), 2) AS discount_investment_usd,
                   ROUND(SUM(net_revenue_usd), 2) AS net_revenue_usd,
                   ROUND(SUM(contribution_margin_usd), 2) AS contribution_margin_usd,
                   ROUND(SUM(contribution_margin_usd) / NULLIF(SUM(net_revenue_usd), 0), 4)
                       AS margin_rate
            FROM fact_order_line GROUP BY 1
            """
        )

        exports = {
            "mart_unit_economics": "unit_economics.csv",
            "mart_customer_value": "customer_value.csv",
            "mart_inventory_health": "inventory_health.csv",
            "mart_promotion_effectiveness": "promotion_effectiveness.csv",
        }
        for table, filename in exports.items():
            target = (export_dir / filename).as_posix().replace("'", "''")
            connection.execute(f"COPY {table} TO '{target}' (HEADER, DELIMITER ',')")
        summary = connection.execute(
            "SELECT COUNT(*), ROUND(SUM(net_revenue_usd), 2) FROM fact_order_line"
        ).fetchone()
        manifest = {
            "run_id": run_id,
            "content_hash": digest,
            "order_lines": summary[0],
            "net_revenue_usd": summary[1],
            "quality_checks": len(checks),
        }
        (export_dir / "run_manifest.json").write_text(
            json.dumps(manifest, indent=2), encoding="utf-8"
        )

    return {**manifest, "skipped": False}

