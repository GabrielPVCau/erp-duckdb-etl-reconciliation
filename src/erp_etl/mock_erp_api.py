"""FastAPI mock paginated ERP REST API for local ingestion and quarantine testing."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import FastAPI, Query

app = FastAPI(
    title="Mock ERP Inventory API",
    version="0.1.0",
    description="Paginated ERP product inventory endpoint with intentional dirty records.",
)

BASE_TIMESTAMP = datetime(2026, 3, 1, 12, 0, 0, tzinfo=UTC)


def build_mock_erp_catalog() -> list[dict[str, Any]]:
    """Return 50 deterministic ERP records: 48 valid SKUs and 2 dirty records."""
    records: list[dict[str, Any]] = []
    warehouses = ("WH-EAST", "WH-WEST", "WH-CENTRAL")

    for idx in range(1, 49):
        records.append(
            {
                "sku": f"SKU-{idx:04d}",
                "product_name": f"Industrial Component #{idx:02d}",
                "warehouse_id": warehouses[(idx - 1) % len(warehouses)],
                "quantity": 100 + (idx * 5),
                "unit_price": round(12.50 + (idx * 1.75), 2),
                "updated_at": (BASE_TIMESTAMP + timedelta(minutes=idx)).isoformat(),
            }
        )

    # Intentional dirty record #1: negative quantity
    records.append(
        {
            "sku": "SKU-9001",
            "product_name": "Damaged Sensor Unit",
            "warehouse_id": "WH-EAST",
            "quantity": -15,
            "unit_price": 49.99,
            "updated_at": (BASE_TIMESTAMP + timedelta(minutes=49)).isoformat(),
        }
    )

    # Intentional dirty record #2: null SKU
    records.append(
        {
            "sku": None,
            "product_name": "Unlabeled Hardware Kit",
            "warehouse_id": "WH-WEST",
            "quantity": 25,
            "unit_price": 19.50,
            "updated_at": (BASE_TIMESTAMP + timedelta(minutes=50)).isoformat(),
        }
    )

    return records


ERP_CATALOG = build_mock_erp_catalog()


@app.get("/health")
def health_check() -> dict[str, str]:
    """Return service health status."""
    return {"status": "ok"}


@app.get("/erp/products")
def list_erp_products(
    page: int = Query(1, ge=1, description="1-indexed page number."),
    limit: int = Query(10, ge=1, le=100, description="Items per page."),
) -> dict[str, Any]:
    """Return a paginated slice of ERP inventory records."""
    total = len(ERP_CATALOG)
    total_pages = max(1, math.ceil(total / limit))
    start = (page - 1) * limit
    end = start + limit
    items = ERP_CATALOG[start:end]

    return {
        "page": page,
        "limit": limit,
        "total": total,
        "total_pages": total_pages,
        "has_next": end < total,
        "items": items,
    }
