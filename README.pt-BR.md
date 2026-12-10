[🇺🇸 English](README.md) · [🇧🇷 Português](README.pt-BR.md)

# ETL ERP-para-DuckDB & Reconciliação de Estoque

[![CI](https://github.com/GabrielPVCau/erp-duckdb-etl-reconciliation/actions/workflows/ci.yml/badge.svg)](https://github.com/GabrielPVCau/erp-duckdb-etl-reconciliation/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/downloads/)
[![DuckDB](https://img.shields.io/badge/DuckDB-1.1%2B-FFF000.svg?logo=duckdb&logoColor=black)](https://duckdb.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115%2B-009688.svg?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Pydantic](https://img.shields.io/badge/Pydantic-v2-E92063.svg?logo=pydantic&logoColor=white)](https://docs.pydantic.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Pipeline de Engenharia de Dados idempotente em Python + DuckDB que extrai snapshots paginados de estoque de uma API REST de ERP, aplica contratos estritos com Pydantic v2, roteia registros inválidos para uma tabela de quarentena auditável e executa reconciliação analítica em SQL contra contagens físicas de armazém.

## Arquitetura

```mermaid
flowchart LR
    A["API ERP Paginada<br/>(FastAPI / httpx)"] --> B{"Portão Pydantic<br/>(ERPProductRecord)"}
    B -- "Válidos (48 SKUs)" --> C["Upsert Idempotente DuckDB<br/>(dim_erp_inventory)"]
    B -- "Inválidos (2 Registros Sujos)" --> D["Tabela de Quarentena<br/>(quarantine_errors)"]
    C --> E["Reconciliação SQL<br/>(reconcile_inventory.sql)"]
    F["Contagens Físicas<br/>(physical_inventory_counts)"] --> E
```

## Decisões e Trade-offs de Engenharia

### 1. Quarentena vs. Fail-Fast em Lote
- **Escolha:** Rotear registros inválidos (`quantity < 0`, `sku` nulo/vazio, `unit_price` negativo) para `quarantine_errors` com `record_hash` SHA-256, `error_reason`, `source_page` e `quarantined_at`, permitindo que os SKUs válidos sigam para `dim_erp_inventory`.
- **Por quê:** Em integrações operacionais de ERP, um único SKU malformado não deve bloquear a visibilidade de estoque do restante do catálogo. A quarentena isola dados sujos para correção na origem sem derrubar o pipeline.

### 2. Upsert Idempotente (`ON CONFLICT DO UPDATE`)
- **Escolha:** Tanto `dim_erp_inventory` (chave `sku`) quanto `quarantine_errors` (chave `record_hash` canônico) usam upserts determinísticos em vez de `INSERT` cego.
- **Por quê:** Retentativas de rede, backfills agendados ou reexecuções manuais produzem exatamente o mesmo estado no DuckDB — zero SKUs duplicados e zero totais inflados.

## Estrutura do Projeto

```text
├── .github/
│   ├── dependabot.yml
│   └── workflows/ci.yml
├── src/erp_etl/
│   ├── __init__.py
│   ├── mock_erp_api.py          # Endpoint FastAPI paginado (48 SKUs válidos + 2 sujos)
│   ├── pipeline.py              # Extrator httpx, portão Pydantic, upserts DuckDB e CLI
│   ├── schemas.py               # Contratos Pydantic v2
│   └── sql/
│       └── reconcile_inventory.sql  # Query analítica FULL OUTER JOIN com alerta > 5%
└── tests/
    └── test_pipeline.py         # Testes de idempotência (3x), quarentena e acurácia SQL
```

## Execução Rápida (Quickstart)

```bash
git clone https://github.com/GabrielPVCau/erp-duckdb-etl-reconciliation.git
cd erp-duckdb-etl-reconciliation

python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

# Executar demonstração completa (FastAPI em processo + DuckDB + reconciliação SQL)
python -m erp_etl.pipeline

# Executar linter e suíte de testes
ruff check .
python -m pytest -v
```

Opcional: subir a API mock do ERP em um servidor HTTP separado:

```bash
uvicorn erp_etl.mock_erp_api:app --reload --port 8000
python -m erp_etl.pipeline --api-url http://127.0.0.1:8000 --db-path inventory.duckdb
```

## Exemplo de Saída da Reconciliação SQL

`src/erp_etl/sql/reconcile_inventory.sql` compara `dim_erp_inventory` com `physical_inventory_counts` e sinaliza qualquer SKU com variação `> 5%` ou ausente em uma das fontes:

| `sku` | `warehouse_id` | `erp_quantity` | `physical_quantity` | `variance_units` | `variance_pct` | `financial_impact` | `reconciliation_status` | `is_flagged` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- | :---: |
| `SKU-0001` | `WH-EAST` | 105 | 89 | -16 | 15.24 | -228.00 | `DISCREPANCY_ALERT` | `true` |
| `SKU-0002` | `WH-WEST` | 110 | 107 | -3 | 2.73 | -48.00 | `MINOR_VARIANCE` | `false` |
| `SKU-0003` | `WH-CENTRAL` | 115 | 115 | 0 | 0.00 | 0.00 | `MATCH` | `false` |

### Exemplo de Execução CLI

```text
ETL Result: {"pages_fetched":5,"total_received":50,"valid_loaded":48,"quarantined":2}
Reconciled SKUs: 48 | Flagged (>5% variance): 1
  ALERT SKU-0001: erp=105, physical=89, variance=15.24%, impact=$-228.0
```
