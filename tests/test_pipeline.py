import json
from pathlib import Path

import duckdb
import polars as pl
import pytest

from src.pipeline import generate_sales, quality_checks, run_pipeline


def test_generator_is_deterministic_and_rejects_empty_input(tmp_path: Path) -> None:
    first = generate_sales(tmp_path / "first.csv", rows=25)
    second = generate_sales(tmp_path / "second.csv", rows=25)
    assert first.read_bytes() == second.read_bytes()
    with pytest.raises(ValueError, match="mayor que cero"):
        generate_sales(tmp_path / "invalid.csv", rows=0)


def test_quality_checks_detect_duplicate_order() -> None:
    frame = pl.DataFrame(
        {
            "order_id": [1, 1],
            "order_date": ["2026-01-01", "2026-01-01"],
            "customer_id": ["C1", "C1"],
            "product": ["A", "A"],
            "channel": ["web", "web"],
            "quantity": [1, 1],
            "unit_price": [10.0, 10.0],
            "unit_cost": [4.0, 4.0],
            "revenue": [10.0, 10.0],
            "cost": [4.0, 4.0],
            "margin": [6.0, 6.0],
        }
    )
    assert quality_checks(frame)["order_id_unique"] is False


def test_pipeline_builds_star_schema_power_bi_export_and_benchmark(tmp_path: Path) -> None:
    benchmark = tmp_path / "benchmark.json"
    metrics = run_pipeline(tmp_path / "data", rows=500, benchmark_path=benchmark)
    assert metrics["input_rows"] == 500
    assert metrics["output_rows"] == 500
    assert metrics["rejected_rows"] == 0
    assert metrics["quality_checks"] == 7
    assert metrics["sql_quality_failures"] == 0
    assert metrics["elapsed_seconds"] > 0
    assert (tmp_path / "data" / "exports" / "power_bi_sales.csv").exists()

    persisted = json.loads(benchmark.read_text(encoding="utf-8"))
    assert persisted["rows"] == 500
    assert persisted["rows_per_second"] > 0
    assert "not a production SLA" in persisted["warning"]
    assert "<svg" in (benchmark.parent / "dashboard_preview.svg").read_text(encoding="utf-8")

    with duckdb.connect(str(tmp_path / "data" / "analytics.duckdb")) as connection:
        fact_rows = connection.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0]
        failed = connection.execute(
            "SELECT COUNT(*) FROM data_quality_results WHERE NOT passed"
        ).fetchone()[0]
        marts = {row[0] for row in connection.execute("SHOW TABLES").fetchall()}

    assert fact_rows == 500
    assert failed == 0
    assert {
        "dim_date",
        "dim_customer",
        "dim_product",
        "dim_channel",
        "fact_sales",
        "mart_daily_sales",
        "mart_product_performance",
        "mart_power_bi_sales",
        "data_quality_results",
    } <= marts
