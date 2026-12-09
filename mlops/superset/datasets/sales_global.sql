-- Dataset: sc_sales_global
-- Source view: bi.sales_global (grouping_level = 7)
-- Grain: one row per run_id (global total)
-- REQUIRED: filter exactly one run_id. Never sum across run_id or grouping levels.
-- Dimensions invoice_month / country / line_category are NULL by construction.
-- signed_line_amount is PROPOSED, not validated net accounting revenue.
SELECT
    run_id,
    grouping_level,
    line_count,
    invoice_count,
    identified_customer_count,
    signed_quantity,
    signed_line_amount,
    gross_sales_amount,
    sales_invoice_count,
    average_sales_invoice_amount
FROM bi.sales_global
WHERE run_id = '{{ run_id }}';
