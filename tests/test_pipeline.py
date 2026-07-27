from pathlib import Path

import duckdb

from src.pipeline import run_pipeline


def test_pipeline_builds_curated_layer_and_marts(tmp_path: Path) -> None:
    metrics = run_pipeline(tmp_path, rows=500)
    assert metrics == {"input_rows": 500, "output_rows": 500}

    with duckdb.connect(str(tmp_path / "analytics.duckdb")) as connection:
        fact_rows = connection.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0]
        marts = {
            row[0]
            for row in connection.execute("SHOW TABLES").fetchall()
        }
    assert fact_rows == 500
    assert {"mart_daily_sales", "mart_product_performance"} <= marts
