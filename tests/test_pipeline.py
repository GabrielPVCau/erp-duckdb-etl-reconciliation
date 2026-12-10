"""Tests for ERP-to-DuckDB ETL idempotency, quarantine routing, and SQL reconciliation."""

from __future__ import annotations

from datetime import UTC, datetime

import duckdb
import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from erp_etl.mock_erp_api import app
from erp_etl.pipeline import (
    init_schema,
    load_physical_counts,
    reconcile_inventory,
    run_pipeline,
    upsert_inventory,
)
from erp_etl.schemas import ERPProductRecord


@pytest.fixture()
def db_conn() -> duckdb.DuckDBPyConnection:
    """Provide an isolated in-memory DuckDB connection per test."""
    conn = duckdb.connect(":memory:")
    init_schema(conn)
    yield conn
    conn.close()


@pytest.fixture()
def erp_client() -> httpx.Client:
    """Provide an in-process TestClient bound to the FastAPI mock ERP app."""
    with TestClient(app, base_url="http://testserver") as client:
        yield client


def test_dirty_data_quarantine(
    db_conn: duckdb.DuckDBPyConnection,
    erp_client: httpx.Client,
) -> None:
    """48 valid rows load into dim_erp_inventory; 2 dirty rows quarantine without crashing."""
    result = run_pipeline(
        api_base_url="http://testserver",
        page_size=10,
        client=erp_client,
        conn=db_conn,
    )

    assert result.pages_fetched == 5
    assert result.total_received == 50
    assert result.valid_loaded == 48
    assert result.quarantined == 2

    valid_count = db_conn.execute("SELECT COUNT(*) FROM dim_erp_inventory").fetchone()[0]
    quarantine_count = db_conn.execute("SELECT COUNT(*) FROM quarantine_errors").fetchone()[0]
    assert valid_count == 48
    assert quarantine_count == 2

    quarantined_rows = db_conn.execute(
        """
        SELECT raw_sku, error_reason, source_page, quarantined_at
        FROM quarantine_errors
        ORDER BY raw_sku NULLS LAST
        """
    ).fetchall()

    # Record with negative quantity (SKU-9001) and record with null SKU
    assert quarantined_rows[0][0] == "SKU-9001"
    assert "quantity" in quarantined_rows[0][1].lower()
    assert quarantined_rows[0][2] == 5
    assert quarantined_rows[0][3] is not None

    assert quarantined_rows[1][0] is None
    assert "sku" in quarantined_rows[1][1].lower()
    assert quarantined_rows[1][2] == 5
    assert quarantined_rows[1][3] is not None


def test_pipeline_idempotency_three_runs(
    db_conn: duckdb.DuckDBPyConnection,
    erp_client: httpx.Client,
) -> None:
    """Running the pipeline 3 times yields the exact same row counts without duplicates."""
    for _ in range(3):
        result = run_pipeline(
            api_base_url="http://testserver",
            page_size=10,
            client=erp_client,
            conn=db_conn,
        )
        assert result.valid_loaded == 48
        assert result.quarantined == 2

    inventory_count = db_conn.execute("SELECT COUNT(*) FROM dim_erp_inventory").fetchone()[0]
    quarantine_count = db_conn.execute("SELECT COUNT(*) FROM quarantine_errors").fetchone()[0]
    assert inventory_count == 48
    assert quarantine_count == 2


def test_sql_reconciliation_accuracy(db_conn: duckdb.DuckDBPyConnection) -> None:
    """SQL reconciliation accurately computes variance %, financial impact, and >5% flags."""
    now = datetime(2026, 3, 1, 12, 0, 0, tzinfo=UTC)
    erp_records = [
        ERPProductRecord(
            sku="SKU-MATCH",
            product_name="Exact Match Item",
            warehouse_id="WH-EAST",
            quantity=100,
            unit_price=10.0,
            updated_at=now,
        ),
        ERPProductRecord(
            sku="SKU-MINOR",
            product_name="Minor Variance Item",
            warehouse_id="WH-EAST",
            quantity=100,
            unit_price=20.0,
            updated_at=now,
        ),
        ERPProductRecord(
            sku="SKU-ALERT",
            product_name="Major Discrepancy Item",
            warehouse_id="WH-WEST",
            quantity=100,
            unit_price=50.0,
            updated_at=now,
        ),
        ERPProductRecord(
            sku="SKU-ZERO-ERP",
            product_name="Zero ERP Stock Item",
            warehouse_id="WH-WEST",
            quantity=0,
            unit_price=15.0,
            updated_at=now,
        ),
        ERPProductRecord(
            sku="SKU-ONLY-ERP",
            product_name="Missing Physical Count Item",
            warehouse_id="WH-CENTRAL",
            quantity=40,
            unit_price=25.0,
            updated_at=now,
        ),
    ]
    upsert_inventory(db_conn, erp_records, ingested_at=now)

    physical_counts = [
        ("SKU-MATCH", "WH-EAST", 100, now),      # 0% -> MATCH
        ("SKU-MINOR", "WH-EAST", 96, now),       # 4% -> MINOR_VARIANCE (not flagged)
        ("SKU-ALERT", "WH-WEST", 85, now),       # 15% -> DISCREPANCY_ALERT (flagged, -$750)
        ("SKU-ZERO-ERP", "WH-WEST", 5, now),     # 0 -> 5 -> DISCREPANCY_ALERT (flagged)
        ("SKU-ONLY-PHYS", "WH-CENTRAL", 12, now),  # MISSING_IN_ERP (flagged)
    ]
    load_physical_counts(db_conn, physical_counts)

    rows = {row["sku"]: row for row in reconcile_inventory(db_conn)}

    assert rows["SKU-MATCH"]["reconciliation_status"] == "MATCH"
    assert rows["SKU-MATCH"]["is_flagged"] is False
    assert rows["SKU-MATCH"]["variance_pct"] == 0.0

    assert rows["SKU-MINOR"]["reconciliation_status"] == "MINOR_VARIANCE"
    assert rows["SKU-MINOR"]["is_flagged"] is False
    assert rows["SKU-MINOR"]["variance_pct"] == 4.0
    assert rows["SKU-MINOR"]["financial_impact"] == -80.0

    assert rows["SKU-ALERT"]["reconciliation_status"] == "DISCREPANCY_ALERT"
    assert rows["SKU-ALERT"]["is_flagged"] is True
    assert rows["SKU-ALERT"]["variance_units"] == -15
    assert rows["SKU-ALERT"]["variance_pct"] == 15.0
    assert rows["SKU-ALERT"]["financial_impact"] == -750.0

    assert rows["SKU-ZERO-ERP"]["reconciliation_status"] == "DISCREPANCY_ALERT"
    assert rows["SKU-ZERO-ERP"]["is_flagged"] is True
    assert rows["SKU-ZERO-ERP"]["variance_pct"] == 100.0

    assert rows["SKU-ONLY-ERP"]["reconciliation_status"] == "MISSING_IN_PHYSICAL"
    assert rows["SKU-ONLY-ERP"]["is_flagged"] is True

    assert rows["SKU-ONLY-PHYS"]["reconciliation_status"] == "MISSING_IN_ERP"
    assert rows["SKU-ONLY-PHYS"]["is_flagged"] is True


def test_schema_validation_rejects_invalid_fields() -> None:
    """Pydantic contract rejects negative quantity, negative price, and blank SKU."""
    now = datetime(2026, 3, 1, 12, 0, 0, tzinfo=UTC)

    with pytest.raises(ValidationError):
        ERPProductRecord(
            sku="   ",
            product_name="Widget",
            quantity=10,
            unit_price=5.0,
            updated_at=now,
        )

    with pytest.raises(ValidationError):
        ERPProductRecord(
            sku="SKU-1",
            product_name="Widget",
            quantity=-1,
            unit_price=5.0,
            updated_at=now,
        )

    with pytest.raises(ValidationError):
        ERPProductRecord(
            sku="SKU-1",
            product_name="Widget",
            quantity=10,
            unit_price=-0.01,
            updated_at=now,
        )
