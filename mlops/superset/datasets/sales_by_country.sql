-- Dataset: sc_sales_by_country
-- Source view: bi.sales_by_country (grouping_level = 5)
-- Grain: one row per (run_id, country)
-- REQUIRED: filter exactly one run_id.
-- invoice_month and line_category are NULL by construction.
-- Distinct invoice/customer counts are not additive across countries.
SELECT
    run_id,
    country,
    grouping_level,
    line_count,
    invoice_count,
    identified_customer_count,
    signed_quantity,
    signed_line_amount,
    gross_sales_amount,
    sales_invoice_count,
    average_sales_invoice_amount
FROM bi.sales_by_country
WHERE run_id = '{{ run_id }}';
