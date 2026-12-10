[🇺🇸 English](README.md) · [🇧🇷 Português](README.pt-BR.md)

# ERP-to-DuckDB ETL & Inventory Reconciliation

[![CI](https://github.com/GabrielPVCau/erp-duckdb-etl-reconciliation/actions/workflows/ci.yml/badge.svg)](https://github.com/GabrielPVCau/erp-duckdb-etl-reconciliation/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/downloads/)
[![DuckDB](https://img.shields.io/badge/DuckDB-1.1%2B-FFF000.svg?logo=duckdb&logoColor=black)](https://duckdb.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115%2B-009688.svg?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Pydantic](https://img.shields.io/badge/Pydantic-v2-E92063.svg?logo=pydantic&logoColor=white)](https://docs.pydantic.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Production-grade, idempotent Python + DuckDB Data Engineering ETL pipeline that extracts paginated inventory snapshots from an ERP REST API, enforces strict Pydantic v2 data contracts, routes malformed payloads to a quarantine audit table, and runs analytical SQL reconciliation against physical warehouse counts.

## Architecture

```mermaid
flowchart LR
    A["Paginated ERP API<br/>(FastAPI / httpx)"] --> B{"Pydantic Gate<br/>(ERPProductRecord)"}
    B -- "Valid (48 SKUs)" --> C["Idempotent DuckDB Upsert<br/>(dim_erp_inventory)"]
    B -- "Invalid (2 Dirty Rows)" --> D["Quarantine Table<br/>(quarantine_errors)"]
    C --> E["SQL Reconciliation<br/>(reconcile_inventory.sql)"]
    F["Physical Counts<br/>(physical_inventory_counts)"] --> E
```

## Key Engineering Trade-offs

### 1. Quarantine vs. Fail-Fast Batch
- **Choice:** Route invalid records (`quantity < 0`, null/blank `sku`, negative `unit_price`) to `quarantine_errors` with their SHA-256 `record_hash`, `error_reason`, `source_page`, and `quarantined_at` timestamp, while allowing valid SKUs to land in `dim_erp_inventory`.
- **Why:** In operational ERP integrations, a single malformed SKU should not block downstream inventory visibility for 99% of the catalog. Quarantine isolates dirty upstream data for remediation without sacrificing pipeline availability.

### 2. Idempotent Upsert (`ON CONFLICT DO UPDATE`)
- **Choice:** Both `dim_erp_inventory` (keyed by `sku`) and `quarantine_errors` (keyed by canonical `record_hash`) use deterministic upserts instead of blind `INSERT` appends.
- **Why:** Network retries, scheduled backfills, or manual re-runs produce the exact same warehouse state—zero duplicate SKUs and zero inflated inventory totals.

## Project Structure

```text
├── .github/
│   ├── dependabot.yml
│   └── workflows/ci.yml
├── src/erp_etl/
│   ├── __init__.py
│   ├── mock_erp_api.py          # FastAPI paginated ERP endpoint (48 valid + 2 dirty SKUs)
│   ├── pipeline.py              # httpx extractor, Pydantic gate, DuckDB upserts & CLI
│   ├── schemas.py               # Pydantic v2 contracts
│   └── sql/
│       └── reconcile_inventory.sql  # Analytical FULL OUTER JOIN variance > 5% query
└── tests/
    └── test_pipeline.py         # Idempotency (3x runs), quarantine, and SQL accuracy tests
```

## Quickstart

```bash
git clone https://github.com/GabrielPVCau/erp-duckdb-etl-reconciliation.git
cd erp-duckdb-etl-reconciliation

python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

# Run the end-to-end demo (in-process FastAPI + DuckDB + SQL reconciliation)
python -m erp_etl.pipeline

# Run linter and test suite
ruff check .
python -m pytest -v
```

Optional: run the mock ERP API as a standalone HTTP server:

```bash
uvicorn erp_etl.mock_erp_api:app --reload --port 8000
python -m erp_etl.pipeline --api-url http://127.0.0.1:8000 --db-path inventory.duckdb
```

## Sample SQL Reconciliation Output

`src/erp_etl/sql/reconcile_inventory.sql` compares `dim_erp_inventory` against `physical_inventory_counts` and flags any SKU with `> 5%` variance or missing in either system:

| `sku` | `warehouse_id` | `erp_quantity` | `physical_quantity` | `variance_units` | `variance_pct` | `financial_impact` | `reconciliation_status` | `is_flagged` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- | :---: |
| `SKU-0001` | `WH-EAST` | 105 | 89 | -16 | 15.24 | -228.00 | `DISCREPANCY_ALERT` | `true` |
| `SKU-0002` | `WH-WEST` | 110 | 107 | -3 | 2.73 | -48.00 | `MINOR_VARIANCE` | `false` |
| `SKU-0003` | `WH-CENTRAL` | 115 | 115 | 0 | 0.00 | 0.00 | `MATCH` | `false` |

### Sample CLI Run

```text
ETL Result: {"pages_fetched":5,"total_received":50,"valid_loaded":48,"quarantined":2}
Reconciled SKUs: 48 | Flagged (>5% variance): 1
  ALERT SKU-0001: erp=105, physical=89, variance=15.24%, impact=$-228.0
```
