CREATE TABLE IF NOT EXISTS customer_dim (
    customer_id STRING,
    customer_name STRING,
    address STRING,
    phone STRING,
    effective_from DATE,
    effective_to DATE,
    is_current BOOLEAN
);