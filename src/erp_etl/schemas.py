"""Pydantic data contracts for ERP inventory ingestion and quarantine."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator


class ERPProductRecord(BaseModel):
    """Validated ERP product inventory record."""

    model_config = ConfigDict(str_strip_whitespace=True)

    sku: str = Field(..., min_length=1, description="Unique stock keeping unit identifier.")
    product_name: str = Field(..., min_length=1, description="Human-readable product title.")
    warehouse_id: str = Field(default="WH-01", min_length=1, description="Warehouse location code.")
    quantity: int = Field(..., ge=0, description="Non-negative on-hand inventory units.")
    unit_price: float = Field(..., ge=0.0, description="Non-negative unit price in USD.")
    updated_at: datetime = Field(..., description="ISO-8601 timestamp of last ERP update.")

    @field_validator("sku")
    @classmethod
    def sku_must_not_be_blank(cls, value: str) -> str:
        """Ensure SKU is non-empty after whitespace stripping."""
        if not value:
            raise ValueError("sku cannot be empty or whitespace")
        return value


class QuarantinedRecord(BaseModel):
    """Metadata and raw payload for an invalid ERP record routed to quarantine."""

    record_hash: str
    raw_sku: str | None = None
    error_reason: str
    raw_payload: str
    source_page: int
    quarantined_at: datetime


class PipelineResult(BaseModel):
    """Summary metrics returned by an ETL pipeline execution."""

    pages_fetched: int
    total_received: int
    valid_loaded: int
    quarantined: int
