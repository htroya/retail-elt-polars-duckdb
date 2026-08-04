from __future__ import annotations

import argparse
import json
import platform
import time
from pathlib import Path

import duckdb
import polars as pl


def generate_sales(path: Path, rows: int = 10_000) -> Path:
    """Generate a deterministic synthetic retail source file."""
    if rows < 1:
        raise ValueError("rows debe ser mayor que cero")
    path.parent.mkdir(parents=True, exist_ok=True)
    products = ["Internet", "Telefonia", "Television", "Cloud"]
    channels = ["digital", "tienda", "call_center"]
    frame = pl.DataFrame(
        {
            "order_id": pl.int_range(1, rows + 1, eager=True),
            "order_date": pl.date_range(
                pl.date(2026, 1, 1),
                pl.date(2026, 3, 31),
                interval="1d",
                eager=True,
            ).gather(pl.int_range(0, rows, eager=True) % 90),
            "customer_id": [f"C{((index * 37) % 1800) + 1:05d}" for index in range(rows)],
            "product": [products[index % len(products)] for index in range(rows)],
            "channel": [channels[(index * 7) % len(channels)] for index in range(rows)],
            "quantity": [(index % 4) + 1 for index in range(rows)],
            "unit_price": [35.0 + (index % 11) * 8.5 for index in range(rows)],
            "unit_cost": [12.0 + (index % 7) * 3.0 for index in range(rows)],
        }
    )
    frame.write_csv(path)
    return path


def quality_checks(frame: pl.DataFrame) -> dict[str, bool]:
    required = ["order_id", "order_date", "customer_id", "product", "channel"]
    return {
        "row_count_positive": frame.height > 0,
        "order_id_unique": frame["order_id"].n_unique() == frame.height,
        "required_fields_not_null": frame.select(required).null_count().sum_horizontal().item() == 0,
        "quantity_positive": frame.filter(pl.col("quantity") <= 0).is_empty(),
        "price_covers_cost": frame.filter(pl.col("unit_price") < pl.col("unit_cost")).is_empty(),
        "revenue_non_negative": frame.filter(pl.col("revenue") < 0).is_empty(),
        "margin_reconciles": frame.filter(
            (pl.col("margin") - (pl.col("revenue") - pl.col("cost"))).abs() > 0.001
        ).is_empty(),
    }


def transform(raw_path: Path, curated_path: Path) -> dict[str, int]:
    curated_path.parent.mkdir(parents=True, exist_ok=True)
    input_rows = pl.scan_csv(raw_path).select(pl.len()).collect().item()
    curated = (
        pl.scan_csv(raw_path, try_parse_dates=True)
        .with_columns(
            (pl.col("quantity") * pl.col("unit_price")).round(2).alias("revenue"),
            (pl.col("quantity") * pl.col("unit_cost")).round(2).alias("cost"),
        )
        .with_columns((pl.col("revenue") - pl.col("cost")).round(2).alias("margin"))
        .filter(
            pl.col("customer_id").is_not_null()
            & (pl.col("quantity") > 0)
            & (pl.col("unit_price") >= pl.col("unit_cost"))
        )
        .collect(engine="streaming")
    )
    checks = quality_checks(curated)
    failed = [name for name, passed in checks.items() if not passed]
    if failed:
        raise ValueError(f"Controles de calidad fallidos: {', '.join(failed)}")
    curated.write_parquet(curated_path, compression="zstd")
    return {
        "input_rows": input_rows,
        "output_rows": curated.height,
        "rejected_rows": input_rows - curated.height,
        "quality_checks": len(checks),
    }


def build_marts(curated_path: Path, database_path: Path, sql_path: Path) -> int:
    database_path.parent.mkdir(parents=True, exist_ok=True)
    safe_path = str(curated_path).replace("\\", "/").replace("'", "''")
    sql = sql_path.read_text(encoding="utf-8").replace("$curated_path", f"'{safe_path}'")
    with duckdb.connect(str(database_path)) as connection:
        connection.execute(sql)
        return connection.execute(
            "SELECT COUNT(*) FROM data_quality_results WHERE NOT passed"
        ).fetchone()[0]


def export_power_bi(database_path: Path, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    target = output_path.as_posix().replace("'", "''")
    with duckdb.connect(str(database_path)) as connection:
        connection.execute(
            f"COPY mart_power_bi_sales TO '{target}' (HEADER, DELIMITER ',')"
        )


def write_dashboard_svg(database_path: Path, output_path: Path) -> None:
    with duckdb.connect(str(database_path)) as connection:
        rows = connection.execute(
            "SELECT product, revenue, margin_rate FROM mart_product_performance ORDER BY revenue DESC"
        ).fetchall()
    maximum = max(row[1] for row in rows)
    bars: list[str] = []
    for index, (product, revenue, margin_rate) in enumerate(rows):
        y = 170 + index * 64
        width = int(390 * revenue / maximum)
        bars.append(
            f'<text x="60" y="{y}" class="label">{product}</text>'
            f'<rect x="190" y="{y - 20}" width="{width}" height="27" rx="5" fill="#7857D9"/>'
            f'<text x="{205 + width}" y="{y}" class="value">USD {revenue:,.0f} · {margin_rate:.1%}</text>'
        )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        f"""<svg xmlns="http://www.w3.org/2000/svg" width="1000" height="500" viewBox="0 0 1000 500">
  <style>
    .title {{ font: 700 27px Arial, sans-serif; fill: #1F2937; }}
    .subtitle {{ font: 15px Arial, sans-serif; fill: #59657A; }}
    .label {{ font: 600 15px Arial, sans-serif; fill: #1F2937; }}
    .value {{ font: 14px Arial, sans-serif; fill: #374151; }}
    .note {{ font: 13px Arial, sans-serif; fill: #6B7280; }}
  </style>
  <rect width="1000" height="500" fill="#F7F7FB"/>
  <rect x="30" y="25" width="940" height="440" rx="18" fill="white" stroke="#DDD8EC"/>
  <text x="60" y="75" class="title">Retail ELT · desempeño por producto</text>
  <text x="60" y="105" class="subtitle">Ingreso sintético y tasa de margen</text>
  {''.join(bars)}
  <text x="60" y="440" class="note">Visualización equivalente generada desde el mart; no es una captura de Power BI.</text>
</svg>
""",
        encoding="utf-8",
    )


def _write_benchmark(path: Path, rows: int, elapsed_seconds: float) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    result = {
        "dataset": "synthetic_retail_sales",
        "rows": rows,
        "elapsed_seconds": round(elapsed_seconds, 6),
        "rows_per_second": round(rows / elapsed_seconds, 2),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "scope": "generate_csv_transform_parquet_build_duckdb_export_csv",
        "warning": "Local single-run benchmark; not a production SLA.",
    }
    path.write_text(json.dumps(result, indent=2), encoding="utf-8")


def run_pipeline(
    root: Path,
    rows: int = 10_000,
    benchmark_path: Path | None = None,
) -> dict[str, int | float]:
    started = time.perf_counter()
    raw_path = root / "raw" / "sales.csv"
    curated_path = root / "curated" / "sales.parquet"
    database_path = root / "analytics.duckdb"
    generate_sales(raw_path, rows=rows)
    metrics = transform(raw_path, curated_path)
    sql_path = Path(__file__).resolve().parents[1] / "sql" / "marts.sql"
    sql_failures = build_marts(curated_path, database_path, sql_path)
    if sql_failures:
        raise ValueError(f"Fallaron {sql_failures} controles SQL")
    export_power_bi(database_path, root / "exports" / "power_bi_sales.csv")
    if benchmark_path is not None:
        write_dashboard_svg(database_path, benchmark_path.parent / "dashboard_preview.svg")
    elapsed = time.perf_counter() - started
    metrics.update({"sql_quality_failures": sql_failures, "elapsed_seconds": round(elapsed, 6)})
    if benchmark_path is not None:
        _write_benchmark(benchmark_path, rows, elapsed)
    return metrics


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ELT comercial con Polars y DuckDB")
    parser.add_argument("--output", type=Path, default=Path("data"))
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--benchmark", type=Path, default=Path("docs/results/benchmark.json"))
    args = parser.parse_args()
    print(run_pipeline(args.output, rows=args.rows, benchmark_path=args.benchmark))
