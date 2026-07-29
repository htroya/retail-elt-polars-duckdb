from __future__ import annotations

import argparse
import json
import logging
from datetime import UTC, date, datetime
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import duckdb
import polars as pl

LOGGER = logging.getLogger("retail_elt")
ROOT = Path(__file__).resolve().parents[1]


def generate_sales(
    path: Path,
    rows: int,
    start_order_id: int = 1,
    invalid_every: int = 0,
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    products = ["Internet", "Telefonia", "Television", "Cloud", "Seguridad"]
    channels = ["digital", "tienda", "call_center", "partners"]
    indices = list(range(rows))
    frame = pl.DataFrame(
        {
            "order_id": [start_order_id + index for index in indices],
            "order_date": [
                date(2026, 1 + ((start_order_id + index) // 28) % 6, 1 + index % 27)
                for index in indices
            ],
            "customer_id": [
                f"C{((start_order_id + index) * 37) % 3_500 + 1:06d}" for index in indices
            ],
            "product": [products[index % len(products)] for index in indices],
            "channel": [channels[(index * 7) % len(channels)] for index in indices],
            "quantity": [(index % 4) + 1 for index in indices],
            "unit_price": [35.0 + (index % 11) * 8.5 for index in indices],
            "unit_cost": [12.0 + (index % 7) * 3.0 for index in indices],
        }
    )
    if invalid_every:
        frame = frame.with_columns(
            pl.when((pl.int_range(0, frame.height) + 1) % invalid_every == 0)
            .then(pl.lit(-1))
            .otherwise(pl.col("quantity"))
            .alias("quantity")
        )
    frame.write_csv(path)
    return path


def _contract(frame: pl.DataFrame) -> None:
    required = {
        "order_id",
        "order_date",
        "customer_id",
        "product",
        "channel",
        "quantity",
        "unit_price",
        "unit_cost",
    }
    missing = sorted(required - set(frame.columns))
    if missing:
        raise ValueError(f"Schema contract failed; missing columns: {missing}")


def ingest_batch(
    raw_path: Path,
    curated_path: Path,
    quarantine_dir: Path,
    batch_id: str,
) -> dict[str, int]:
    curated_path.parent.mkdir(parents=True, exist_ok=True)
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    raw = pl.read_csv(raw_path, try_parse_dates=True)
    _contract(raw)
    enriched = raw.with_columns(
        (pl.col("quantity") * pl.col("unit_price")).round(2).alias("revenue"),
        (pl.col("quantity") * pl.col("unit_cost")).round(2).alias("cost"),
    ).with_columns(
        (pl.col("revenue") - pl.col("cost")).round(2).alias("margin"),
        pl.lit(batch_id).alias("batch_id"),
        pl.lit(raw_path.name).alias("source_file"),
        pl.lit(datetime.now(UTC)).alias("ingested_at"),
    )
    valid_expression = (
        pl.col("order_id").is_not_null()
        & pl.col("customer_id").is_not_null()
        & (pl.col("quantity") > 0)
        & (pl.col("unit_price") > 0)
        & (pl.col("unit_cost") >= 0)
        & (pl.col("unit_price") >= pl.col("unit_cost"))
    )
    valid = enriched.filter(valid_expression).unique(subset=["order_id"], keep="last")
    rejected = enriched.filter(~valid_expression).with_columns(
        pl.lit("BUSINESS_RULE_VIOLATION").alias("rejection_reason")
    )
    if rejected.height:
        rejected.write_parquet(
            quarantine_dir / f"{batch_id}.parquet",
            compression="zstd",
        )

    if curated_path.exists():
        current = pl.read_parquet(curated_path)
        snapshot = pl.concat([current, valid], how="diagonal_relaxed").unique(
            subset=["order_id"],
            keep="last",
            maintain_order=True,
        )
    else:
        snapshot = valid
    snapshot = snapshot.sort("order_id")
    temporary = curated_path.with_suffix(".tmp.parquet")
    snapshot.write_parquet(temporary, compression="zstd")
    temporary.replace(curated_path)
    return {
        "input_rows": raw.height,
        "accepted_rows": valid.height,
        "rejected_rows": rejected.height,
        "snapshot_rows": snapshot.height,
    }


def build_marts(curated_path: Path, database_path: Path) -> None:
    database_path.parent.mkdir(parents=True, exist_ok=True)
    safe_path = str(curated_path).replace("\\", "/").replace("'", "''")
    sql = (ROOT / "sql" / "marts.sql").read_text(encoding="utf-8").replace(
        "$curated_path",
        f"'{safe_path}'",
    )
    with duckdb.connect(str(database_path)) as connection:
        connection.execute("BEGIN TRANSACTION")
        try:
            connection.execute(sql)
            connection.execute("COMMIT")
        except Exception:
            connection.execute("ROLLBACK")
            raise


def run_pipeline(
    root: Path,
    rows: int = 10_000,
    batches: int = 3,
    invalid_every: int = 97,
) -> dict[str, object]:
    if rows < batches or batches < 1:
        raise ValueError("rows must be greater than or equal to batches")
    run_id = str(uuid4())
    started_at = datetime.now(UTC)
    timer = perf_counter()
    curated_path = root / "curated" / "sales.parquet"
    quarantine = root / "quarantine"
    batch_size = rows // batches
    batch_metrics: list[dict[str, int | str]] = []

    for batch_index in range(batches):
        current_rows = batch_size if batch_index < batches - 1 else rows - batch_size * batch_index
        batch_id = f"{run_id[:8]}-{batch_index + 1:03d}"
        raw_path = root / "raw" / f"sales-{batch_index + 1:03d}.csv"
        generate_sales(
            raw_path,
            rows=current_rows,
            start_order_id=batch_index * batch_size + 1,
            invalid_every=invalid_every,
        )
        metrics = ingest_batch(raw_path, curated_path, quarantine, batch_id)
        batch_metrics.append({"batch_id": batch_id, **metrics})

    database_path = root / "analytics.duckdb"
    build_marts(curated_path, database_path)
    duration = round(perf_counter() - timer, 4)
    totals = {
        "input_rows": sum(int(item["input_rows"]) for item in batch_metrics),
        "accepted_rows": sum(int(item["accepted_rows"]) for item in batch_metrics),
        "rejected_rows": sum(int(item["rejected_rows"]) for item in batch_metrics),
        "snapshot_rows": int(batch_metrics[-1]["snapshot_rows"]),
    }
    with duckdb.connect(str(database_path)) as connection:
        connection.execute(
            """
            INSERT INTO etl_run
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                run_id,
                started_at,
                datetime.now(UTC),
                "SUCCEEDED",
                totals["input_rows"],
                totals["accepted_rows"],
                totals["rejected_rows"],
                duration,
            ],
        )
        mart_counts = {
            table: connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in [
                "mart_daily_sales",
                "mart_product_performance",
                "mart_channel_performance",
                "mart_customer_value",
            ]
        }
    manifest = {
        "run_id": run_id,
        "status": "SUCCEEDED",
        "started_at": started_at.isoformat(),
        "duration_seconds": duration,
        "totals": totals,
        "batches": batch_metrics,
        "marts": mart_counts,
    }
    (root / "run_manifest.json").write_text(
        json.dumps(manifest, indent=2),
        encoding="utf-8",
    )
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Incremental retail ELT platform")
    parser.add_argument("--output", type=Path, default=Path("data"))
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--batches", type=int, default=3)
    parser.add_argument("--invalid-every", type=int, default=97)
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper()),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    LOGGER.info("Starting incremental ELT")
    result = run_pipeline(args.output, args.rows, args.batches, args.invalid_every)
    LOGGER.info("ELT completed: %s", json.dumps(result["totals"]))


if __name__ == "__main__":
    main()
