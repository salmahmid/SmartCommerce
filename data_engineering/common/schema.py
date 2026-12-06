BUSINESS_COLUMNS = [
    "Invoice",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "Price",
    "Customer ID",
    "Country",
]

# Technical bronze columns. The leading underscore keeps them apart from
# the eight source columns, which are preserved as published.
BRONZE_TECHNICAL_COLUMNS = [
    "_source_row_id",
    "_source_file",
    "_source_sheet",
    "_source_row_number",
    "_excel_row_number",
    "_ingestion_mode",
    "_ingestion_timestamp",
    "_batch_id",
    "_bronze_event_id",
    "_event_timestamp",
]

RULE_SET_VERSION = "silver-rules-v1-proposed"

GOLD_FACT_COLUMNS = [
    "source_row_id",
    "invoice",
    "invoice_date",
    "business_timestamp",
    "stock_code",
    "description",
    "quantity",
    "price",
    "price_raw",
    "line_amount",
    "customer_id",
    "customer_id_missing",
    "country",
    "is_cancellation_candidate",
    "quality_flags",
    "quality_status",
    "rule_set_version",
    "seen_in_batch",
    "seen_in_stream",
    "bronze_event_count",
    "first_ingestion_timestamp",
    "last_ingestion_timestamp",
    "selected_ingestion_mode",
    "selected_ingestion_timestamp",
    "event_timestamp",
    "bronze_event_id",
    "source_file",
    "source_sheet",
    "source_row_number",
    "excel_row_number",
    "batch_id",
]
