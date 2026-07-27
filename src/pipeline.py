from __future__ import annotations

import argparse
from pathlib import Path

import duckdb
import polars as pl


def generate_sales(path: Path, rows: int = 10_000) -> Path:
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
            "customer_id": [
                f"C{((index * 37) % 1800) + 1:05d}" for index in range(rows)
            ],
            "product": [products[index % len(products)] for index in range(rows)],
            "channel": [channels[(index * 7) % len(channels)] for index in range(rows)],
            "quantity": [(index % 4) + 1 for index in range(rows)],
            "unit_price": [35.0 + (index % 11) * 8.5 for index in range(rows)],
            "unit_cost": [12.0 + (index % 7) * 3.0 for index in range(rows)],
        }
    )
    frame.write_csv(path)
    return path


def transform(raw_path: Path, curated_path: Path) -> dict[str, int]:
    curated_path.parent.mkdir(parents=True, exist_ok=True)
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
    if any(value > 0 for value in curated.null_count().row(0)):
        raise ValueError("La capa curada contiene valores nulos.")
    curated.write_parquet(curated_path, compression="zstd")
    return {"input_rows": pl.scan_csv(raw_path).select(pl.len()).collect().item(), "output_rows": curated.height}


def build_marts(curated_path: Path, database_path: Path, sql_path: Path) -> None:
    database_path.parent.mkdir(parents=True, exist_ok=True)
    safe_path = str(curated_path).replace("\\", "/").replace("'", "''")
    sql = sql_path.read_text(encoding="utf-8").replace(
        "$curated_path",
        f"'{safe_path}'",
    )
    with duckdb.connect(str(database_path)) as connection:
        connection.execute(sql)


def run_pipeline(root: Path, rows: int = 10_000) -> dict[str, int]:
    raw_path = root / "raw" / "sales.csv"
    curated_path = root / "curated" / "sales.parquet"
    database_path = root / "analytics.duckdb"
    generate_sales(raw_path, rows=rows)
    metrics = transform(raw_path, curated_path)
    build_marts(
        curated_path,
        database_path,
        Path(__file__).resolve().parents[1] / "sql" / "marts.sql",
    )
    return metrics


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ELT comercial con Polars y DuckDB")
    parser.add_argument("--output", type=Path, default=Path("data"))
    parser.add_argument("--rows", type=int, default=10_000)
    args = parser.parse_args()
    print(run_pipeline(args.output, rows=args.rows))
