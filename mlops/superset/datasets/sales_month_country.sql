-- Dataset: sc_sales_month_country
-- Source view: bi.sales_month_country (grouping_level = 1)
-- Grain: one row per (run_id, invoice_month, country)
-- REQUIRED: filter exactly one run_id.
-- line_category is NULL by construction.
-- Distinct counts are not additive across months or countries.
SELECT
    run_id,
    invoice_month,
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
FROM bi.sales_month_country
WHERE run_id = '{{ run_id }}';
