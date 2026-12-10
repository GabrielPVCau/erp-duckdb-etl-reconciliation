-- Analytical inventory reconciliation: ERP system state vs. physical warehouse counts.
-- Flags any SKU with an absolute quantity variance > 5% or missing in either source.

WITH joined_inventory AS (
    SELECT
        COALESCE(e.sku, p.sku) AS sku,
        COALESCE(e.product_name, 'UNREGISTERED_SKU') AS product_name,
        COALESCE(e.warehouse_id, p.warehouse_id) AS warehouse_id,
        e.quantity AS erp_quantity,
        p.counted_quantity AS physical_quantity,
        COALESCE(e.unit_price, 0.0) AS unit_price,
        p.counted_at AS physical_counted_at
    FROM dim_erp_inventory AS e
    FULL OUTER JOIN physical_inventory_counts AS p
        ON e.sku = p.sku
),
scored AS (
    SELECT
        sku,
        product_name,
        warehouse_id,
        COALESCE(erp_quantity, 0) AS erp_quantity,
        COALESCE(physical_quantity, 0) AS physical_quantity,
        COALESCE(physical_quantity, 0) - COALESCE(erp_quantity, 0) AS variance_units,
        CASE
            WHEN erp_quantity IS NULL OR physical_quantity IS NULL THEN 100.0
            WHEN erp_quantity = 0 AND physical_quantity = 0 THEN 0.0
            WHEN erp_quantity = 0 AND physical_quantity <> 0 THEN 100.0
            ELSE ROUND(
                ABS(physical_quantity - erp_quantity) * 100.0 / erp_quantity,
                2
            )
        END AS variance_pct,
        ROUND(
            (COALESCE(physical_quantity, 0) - COALESCE(erp_quantity, 0)) * unit_price,
            2
        ) AS financial_impact,
        CASE
            WHEN erp_quantity IS NULL THEN 'MISSING_IN_ERP'
            WHEN physical_quantity IS NULL THEN 'MISSING_IN_PHYSICAL'
            WHEN erp_quantity = 0 AND physical_quantity = 0 THEN 'MATCH'
            WHEN erp_quantity = 0 AND physical_quantity <> 0 THEN 'DISCREPANCY_ALERT'
            WHEN ABS(physical_quantity - erp_quantity) * 1.0 / erp_quantity > 0.05
                THEN 'DISCREPANCY_ALERT'
            WHEN physical_quantity = erp_quantity THEN 'MATCH'
            ELSE 'MINOR_VARIANCE'
        END AS reconciliation_status,
        CASE
            WHEN erp_quantity IS NULL OR physical_quantity IS NULL THEN TRUE
            WHEN erp_quantity = 0 AND physical_quantity <> 0 THEN TRUE
            WHEN erp_quantity > 0
                AND ABS(physical_quantity - erp_quantity) * 1.0 / erp_quantity > 0.05
                THEN TRUE
            ELSE FALSE
        END AS is_flagged,
        physical_counted_at
    FROM joined_inventory
)
SELECT
    sku,
    product_name,
    warehouse_id,
    erp_quantity,
    physical_quantity,
    variance_units,
    variance_pct,
    financial_impact,
    reconciliation_status,
    is_flagged,
    physical_counted_at
FROM scored
ORDER BY is_flagged DESC, ABS(variance_pct) DESC, sku ASC;
