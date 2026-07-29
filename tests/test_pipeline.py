from pathlib import Path

import duckdb
import polars as pl

from src.pipeline import generate_sales, ingest_batch, run_pipeline


def test_incremental_merge_is_idempotent(tmp_path: Path) -> None:
    raw = generate_sales(tmp_path / "raw.csv", rows=100, invalid_every=10)
    curated = tmp_path / "curated.parquet"
    first = ingest_batch(raw, curated, tmp_path / "quarantine", "batch-1")
    second = ingest_batch(raw, curated, tmp_path / "quarantine", "batch-2")
    assert first["accepted_rows"] == 90
    assert first["rejected_rows"] == 10
    assert second["snapshot_rows"] == 90
    assert pl.read_parquet(curated)["order_id"].n_unique() == 90


def test_pipeline_builds_quarantine_audit_and_four_marts(tmp_path: Path) -> None:
    manifest = run_pipeline(tmp_path, rows=600, batches=3, invalid_every=50)
    assert manifest["status"] == "SUCCEEDED"
    assert manifest["totals"]["input_rows"] == 600
    assert manifest["totals"]["rejected_rows"] == 12
    assert (tmp_path / "run_manifest.json").exists()
    assert list((tmp_path / "quarantine").glob("*.parquet"))

    with duckdb.connect(str(tmp_path / "analytics.duckdb")) as connection:
        tables = {row[0] for row in connection.execute("SHOW TABLES").fetchall()}
        audit_rows = connection.execute("SELECT COUNT(*) FROM etl_run").fetchone()[0]
        fact_rows = connection.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0]
    assert {
        "mart_daily_sales",
        "mart_product_performance",
        "mart_channel_performance",
        "mart_customer_value",
    } <= tables
    assert audit_rows == 1
    assert fact_rows == manifest["totals"]["snapshot_rows"]
