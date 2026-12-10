# Contributing

Thank you for your interest in contributing to **erp-duckdb-etl-reconciliation**!

## Development Setup

1. Clone the repository and create a virtual environment:
   ```bash
   git clone https://github.com/GabrielPVCau/erp-duckdb-etl-reconciliation.git
   cd erp-duckdb-etl-reconciliation
   python -m venv .venv
   source .venv/bin/activate  # On Windows: .venv\Scripts\activate
   pip install -e ".[dev]"
   ```

2. Run linting and tests before committing:
   ```bash
   ruff check .
   python -m pytest -v
   ```

## Pull Request Guidelines

- Keep changes focused and well-tested.
- Maintain strict Pydantic validation contracts and idempotent DuckDB operations.
- Ensure `ruff check .` and `pytest -v` pass with zero errors.
