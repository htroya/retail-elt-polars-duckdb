from pathlib import Path

import duckdb
import pytest

from src.retail_platform import build_retail_platform, evaluate_bundle_quality, generate_retail_bundle


def test_bundle_covers_commercial_domains_and_is_deterministic() -> None:
    first = generate_retail_bundle(rows=500, seed=21)
    second = generate_retail_bundle(rows=500, seed=21)
    assert set(first) == {"orders", "returns", "promotions", "inventory", "fx_rates"}
    assert all(first[name].equals(second[name]) for name in first)
    assert all(evaluate_bundle_quality(first).values())


def test_bundle_rejects_too_few_rows() -> None:
    with pytest.raises(ValueError, match="al menos 100"):
        generate_retail_bundle(rows=20)


def test_platform_builds_profitability_inventory_rfm_and_ledger(tmp_path: Path) -> None:
    bundle = generate_retail_bundle(rows=1_200, seed=4)
    database = tmp_path / "retail.duckdb"
    exports = tmp_path / "exports"
    first = build_retail_platform(database, exports, bundle, run_id="batch-2026-08")
    second = build_retail_platform(database, exports, bundle, run_id="batch-2026-08")
    assert first["skipped"] is False
    assert second["skipped"] is True
    assert first["order_lines"] == 1_200
    assert first["net_revenue_usd"] > 0
    assert {path.name for path in exports.iterdir()} == {
        "unit_economics.csv",
        "customer_value.csv",
        "inventory_health.csv",
        "promotion_effectiveness.csv",
        "run_manifest.json",
    }
    with duckdb.connect(str(database)) as connection:
        tables = {row[0] for row in connection.execute("SHOW TABLES").fetchall()}
        risky = connection.execute(
            "SELECT COUNT(*) FROM mart_inventory_health WHERE stockout_risk"
        ).fetchone()[0]
    assert risky >= 0
    assert {
        "fact_order_line",
        "fact_return",
        "fact_inventory_snapshot",
        "mart_unit_economics",
        "mart_customer_value",
        "mart_inventory_health",
        "mart_promotion_effectiveness",
        "quarantine_order_line",
        "load_ledger",
    } <= tables
