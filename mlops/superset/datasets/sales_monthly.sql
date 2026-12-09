-- Dataset: sc_sales_monthly
-- Source view: bi.sales_monthly (grouping_level = 3)
-- Grain: one row per (run_id, invoice_month)
-- REQUIRED: filter exactly one run_id.
-- country and line_category are NULL by construction — do not apply country/category filters here.
SELECT
    run_id,
    invoice_month,
    grouping_level,
    line_count,
    invoice_count,
    identified_customer_count,
    signed_quantity,
    signed_line_amount,
    gross_sales_amount,
    sales_invoice_count,
    average_sales_invoice_amount
FROM bi.sales_monthly
WHERE run_id = '{{ run_id }}';
