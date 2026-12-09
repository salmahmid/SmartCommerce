-- Dataset: sc_sales_by_category
-- Source view: bi.sales_by_category (grouping_level = 6)
-- Grain: one row per (run_id, line_category)
-- REQUIRED: filter exactly one run_id.
-- invoice_month and country are NULL by construction.
SELECT
    run_id,
    line_category,
    grouping_level,
    line_count,
    invoice_count,
    identified_customer_count,
    signed_quantity,
    signed_line_amount,
    gross_sales_amount,
    sales_invoice_count,
    average_sales_invoice_amount
FROM bi.sales_by_category
WHERE run_id = '{{ run_id }}';
