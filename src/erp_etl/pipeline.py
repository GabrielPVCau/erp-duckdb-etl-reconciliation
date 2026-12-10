"""Idempotent DuckDB ETL pipeline for paginated ERP inventory and SQL reconciliation."""

from __future__ import annotations

import argparse
import hashlib
import json
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import httpx
from pydantic import ValidationError

from erp_etl.schemas import ERPProductRecord, PipelineResult, QuarantinedRecord

SQL_DIR = Path(__file__).resolve().parent / "sql"


def init_schema(conn: duckdb.DuckDBPyConnection) -> None:
    """Create target warehouse, quarantine, and physical count tables if absent."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS dim_erp_inventory (
            sku VARCHAR PRIMARY KEY,
            product_name VARCHAR NOT NULL,
            warehouse_id VARCHAR NOT NULL,
            quantity INTEGER NOT NULL CHECK (quantity >= 0),
            unit_price DOUBLE NOT NULL CHECK (unit_price >= 0),
            updated_at TIMESTAMP NOT NULL,
            ingested_at TIMESTAMP NOT NULL
        );
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS quarantine_errors (
            record_hash VARCHAR PRIMARY KEY,
            raw_sku VARCHAR,
            error_reason VARCHAR NOT NULL,
            raw_payload VARCHAR NOT NULL,
            source_page INTEGER NOT NULL,
            quarantined_at TIMESTAMP NOT NULL
        );
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS physical_inventory_counts (
            sku VARCHAR PRIMARY KEY,
            warehouse_id VARCHAR NOT NULL,
            counted_quantity INTEGER NOT NULL CHECK (counted_quantity >= 0),
            counted_at TIMESTAMP NOT NULL
        );
        """
    )


def _canonical_hash(payload: dict[str, Any]) -> str:
    """Compute deterministic SHA-256 hash of a raw JSON payload."""
    canonical = json.dumps(payload, sort_keys=True, default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def fetch_paginated_products(
    client: httpx.Client,
    base_url: str,
    page_size: int = 10,
) -> tuple[int, list[tuple[int, dict[str, Any]]]]:
    """Extract all pages from the paginated ERP REST API."""
    page = 1
    pages_fetched = 0
    collected: list[tuple[int, dict[str, Any]]] = []

    while True:
        response = client.get(
            f"{base_url.rstrip('/')}/erp/products",
            params={"page": page, "limit": page_size},
        )
        response.raise_for_status()
        payload = response.json()
        pages_fetched += 1

        items = payload.get("items", [])
        for item in items:
            collected.append((page, item))

        if not payload.get("has_next", False) or not items:
            break
        page += 1

    return pages_fetched, collected


def validate_records(
    raw_items: Iterable[tuple[int, dict[str, Any]]],
    now: datetime | None = None,
) -> tuple[list[ERPProductRecord], list[QuarantinedRecord]]:
    """Gate raw ERP payloads through Pydantic, routing failures to quarantine."""
    timestamp = now or datetime.now(UTC)
    valid: list[ERPProductRecord] = []
    quarantined: list[QuarantinedRecord] = []

    for page_num, item in raw_items:
        try:
            valid.append(ERPProductRecord.model_validate(item))
        except ValidationError as exc:
            reasons = "; ".join(
                f"{'.'.join(str(loc) for loc in err['loc'])}: {err['msg']}"
                for err in exc.errors()
            )
            raw_sku = item.get("sku")
            quarantined.append(
                QuarantinedRecord(
                    record_hash=_canonical_hash(item),
                    raw_sku=str(raw_sku) if raw_sku is not None else None,
                    error_reason=reasons,
                    raw_payload=json.dumps(item, sort_keys=True, default=str),
                    source_page=page_num,
                    quarantined_at=timestamp,
                )
            )

    return valid, quarantined


def upsert_inventory(
    conn: duckdb.DuckDBPyConnection,
    records: Sequence[ERPProductRecord],
    ingested_at: datetime | None = None,
) -> int:
    """Idempotently upsert valid ERP inventory records into DuckDB."""
    if not records:
        return 0

    now = ingested_at or datetime.now(UTC)
    rows = [
        (
            rec.sku,
            rec.product_name,
            rec.warehouse_id,
            rec.quantity,
            rec.unit_price,
            rec.updated_at,
            now,
        )
        for rec in records
    ]
    conn.executemany(
        """
        INSERT INTO dim_erp_inventory (
            sku, product_name, warehouse_id, quantity, unit_price, updated_at, ingested_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (sku) DO UPDATE SET
            product_name = EXCLUDED.product_name,
            warehouse_id = EXCLUDED.warehouse_id,
            quantity = EXCLUDED.quantity,
            unit_price = EXCLUDED.unit_price,
            updated_at = EXCLUDED.updated_at,
            ingested_at = EXCLUDED.ingested_at;
        """,
        rows,
    )
    return len(rows)


def upsert_quarantine(
    conn: duckdb.DuckDBPyConnection,
    records: Sequence[QuarantinedRecord],
) -> int:
    """Idempotently record invalid payloads into the quarantine_errors table."""
    if not records:
        return 0

    rows = [
        (
            rec.record_hash,
            rec.raw_sku,
            rec.error_reason,
            rec.raw_payload,
            rec.source_page,
            rec.quarantined_at,
        )
        for rec in records
    ]
    conn.executemany(
        """
        INSERT INTO quarantine_errors (
            record_hash, raw_sku, error_reason, raw_payload, source_page, quarantined_at
        )
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (record_hash) DO UPDATE SET
            error_reason = EXCLUDED.error_reason,
            source_page = EXCLUDED.source_page,
            quarantined_at = EXCLUDED.quarantined_at;
        """,
        rows,
    )
    return len(rows)


def load_physical_counts(
    conn: duckdb.DuckDBPyConnection,
    counts: Sequence[tuple[str, str, int, datetime]],
) -> int:
    """Idempotently upsert physical warehouse count snapshots."""
    if not counts:
        return 0

    init_schema(conn)
    conn.executemany(
        """
        INSERT INTO physical_inventory_counts (
            sku, warehouse_id, counted_quantity, counted_at
        )
        VALUES (?, ?, ?, ?)
        ON CONFLICT (sku) DO UPDATE SET
            warehouse_id = EXCLUDED.warehouse_id,
            counted_quantity = EXCLUDED.counted_quantity,
            counted_at = EXCLUDED.counted_at;
        """,
        list(counts),
    )
    return len(counts)


def reconcile_inventory(conn: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    """Execute the analytical SQL reconciliation query and return row dicts."""
    sql_path = SQL_DIR / "reconcile_inventory.sql"
    query = sql_path.read_text(encoding="utf-8")
    cursor = conn.execute(query)
    columns = [desc[0] for desc in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def run_pipeline(
    db_path: str | Path = ":memory:",
    api_base_url: str = "http://127.0.0.1:8000",
    page_size: int = 10,
    client: httpx.Client | None = None,
    conn: duckdb.DuckDBPyConnection | None = None,
) -> PipelineResult:
    """Run the full paginated extract -> Pydantic gate -> DuckDB upsert ETL pipeline."""
    owns_conn = conn is None
    active_conn = conn or duckdb.connect(str(db_path))

    owns_client = client is None
    active_client = client or httpx.Client(timeout=10.0)

    try:
        init_schema(active_conn)
        pages_fetched, raw_items = fetch_paginated_products(
            client=active_client,
            base_url=api_base_url,
            page_size=page_size,
        )
        valid_records, quarantined_records = validate_records(raw_items)
        loaded_count = upsert_inventory(active_conn, valid_records)
        quarantined_count = upsert_quarantine(active_conn, quarantined_records)

        return PipelineResult(
            pages_fetched=pages_fetched,
            total_received=len(raw_items),
            valid_loaded=loaded_count,
            quarantined=quarantined_count,
        )
    finally:
        if owns_client:
            active_client.close()
        if owns_conn:
            active_conn.close()


def main() -> None:
    """CLI entrypoint demonstrating an end-to-end local run with reconciliation."""
    parser = argparse.ArgumentParser(description="Run the ERP-to-DuckDB ETL pipeline.")
    parser.add_argument("--db-path", default=":memory:", help="DuckDB database file path.")
    parser.add_argument(
        "--api-url",
        default=None,
        help="Optional live ERP API base URL. Uses in-process FastAPI app if omitted.",
    )
    parser.add_argument("--page-size", type=int, default=10, help="Pagination size.")
    args = parser.parse_args()

    conn = duckdb.connect(args.db_path)
    try:
        if args.api_url:
            result = run_pipeline(
                db_path=args.db_path,
                api_base_url=args.api_url,
                page_size=args.page_size,
                conn=conn,
            )
        else:
            from fastapi.testclient import TestClient

            from erp_etl.mock_erp_api import app

            with TestClient(app, base_url="http://testserver") as client:
                result = run_pipeline(
                    api_base_url="http://testserver",
                    page_size=args.page_size,
                    client=client,
                    conn=conn,
                )

        # Seed sample physical counts for demonstration
        now = datetime.now(UTC)
        erp_rows = conn.execute(
            "SELECT sku, warehouse_id, quantity FROM dim_erp_inventory ORDER BY sku"
        ).fetchall()
        sample_counts = []
        for idx, (sku, wh, qty) in enumerate(erp_rows):
            if idx == 0:
                counted = int(qty * 0.85)  # 15% shrinkage -> flagged
            elif idx == 1:
                counted = int(qty * 0.98)  # 2% minor variance -> not flagged
            else:
                counted = qty
            sample_counts.append((sku, wh, counted, now))

        load_physical_counts(conn, sample_counts)
        report = reconcile_inventory(conn)
        flagged = [row for row in report if row["is_flagged"]]

        print(f"ETL Result: {result.model_dump_json()}")
        print(f"Reconciled SKUs: {len(report)} | Flagged (>5% variance): {len(flagged)}")
        for row in flagged:
            print(
                f"  ALERT {row['sku']}: erp={row['erp_quantity']}, "
                f"physical={row['physical_quantity']}, "
                f"variance={row['variance_pct']}%, impact=${row['financial_impact']}"
            )
    finally:
        conn.close()


if __name__ == "__main__":
    main()
