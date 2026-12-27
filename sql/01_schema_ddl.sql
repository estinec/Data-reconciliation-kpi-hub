PRAGMA foreign_keys = ON;

-- Dimension tables
CREATE TABLE IF NOT EXISTS dim_store (
    store_id INTEGER PRIMARY KEY AUTOINCREMENT,
    store_code TEXT NOT NULL UNIQUE,
    store_name TEXT NOT NULL,
    region TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS dim_product (
    product_id INTEGER PRIMARY KEY AUTOINCREMENT,
    sku TEXT NOT NULL UNIQUE,
    product_name TEXT NOT NULL,
    category TEXT NOT NULL,
    unit_of_measure TEXT NOT NULL CHECK (unit_of_measure IN ('EA', 'CASE', 'KG', 'L')),
    unit_cost REAL NOT NULL CHECK (unit_cost >= 0),
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY, -- YYYYMMDD
    full_date TEXT NOT NULL UNIQUE, -- YYYY-MM-DD
    day_name TEXT NOT NULL,
    week_of_year INTEGER NOT NULL CHECK (week_of_year BETWEEN 1 AND 53),
    month_num INTEGER NOT NULL CHECK (month_num BETWEEN 1 AND 12),
    year_num INTEGER NOT NULL CHECK (year_num >= 2000)
);

-- Staging tables (preserve raw source identifiers & ingestion timestamps)
CREATE TABLE IF NOT EXISTS stg_pos_sales (
    staging_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    source_file TEXT NOT NULL,
    source_row_num INTEGER NOT NULL,
    transaction_id TEXT NOT NULL,
    store_code TEXT,
    sku TEXT NOT NULL,
    sale_date TEXT NOT NULL,
    quantity REAL NOT NULL,
    unit_price REAL NOT NULL,
    unit_of_measure TEXT NOT NULL,
    ingested_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS stg_warehouse_shipments (
    staging_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    source_file TEXT NOT NULL,
    source_row_num INTEGER NOT NULL,
    shipment_id TEXT NOT NULL,
    store_code TEXT,
    sku TEXT NOT NULL,
    ship_date TEXT NOT NULL,
    shipped_qty REAL NOT NULL,
    unit_of_measure TEXT NOT NULL,
    promised_at TEXT NOT NULL,
    delivered_at TEXT,
    ingested_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS stg_inventory_snapshots (
    staging_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    source_file TEXT NOT NULL,
    source_row_num INTEGER NOT NULL,
    snapshot_date TEXT NOT NULL,
    store_code TEXT NOT NULL,
    sku TEXT NOT NULL,
    available_qty REAL NOT NULL,
    ingested_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Warehouse fact & observation tables (locked for the 5 headline KPIs)
CREATE TABLE IF NOT EXISTS fact_pos_sales (
    pos_line_id INTEGER PRIMARY KEY AUTOINCREMENT,
    transaction_id TEXT NOT NULL,
    store_id INTEGER NOT NULL REFERENCES dim_store(store_id),
    product_id INTEGER NOT NULL REFERENCES dim_product(product_id),
    date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
    sale_date TEXT NOT NULL,
    quantity REAL NOT NULL CHECK (quantity > 0),
    unit_price REAL NOT NULL CHECK (unit_price >= 0),
    sales_amount REAL NOT NULL CHECK (sales_amount >= 0),
    unit_of_measure TEXT NOT NULL CHECK (unit_of_measure IN ('EA', 'CASE', 'KG', 'L')),
    source_run_id TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (transaction_id, product_id)
);

CREATE TABLE IF NOT EXISTS fact_warehouse_shipments (
    shipment_line_id INTEGER PRIMARY KEY AUTOINCREMENT,
    shipment_id TEXT NOT NULL,
    store_id INTEGER NOT NULL REFERENCES dim_store(store_id),
    product_id INTEGER NOT NULL REFERENCES dim_product(product_id),
    date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
    ship_date TEXT NOT NULL,
    shipped_qty REAL NOT NULL CHECK (shipped_qty > 0),
    unit_of_measure TEXT NOT NULL CHECK (unit_of_measure IN ('EA', 'CASE', 'KG', 'L')),
    promised_at TEXT NOT NULL,
    delivered_at TEXT,
    source_run_id TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (shipment_id, product_id)
);

CREATE TABLE IF NOT EXISTS inventory_snapshots (
    snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT,
    snapshot_date TEXT NOT NULL,
    date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
    store_id INTEGER NOT NULL REFERENCES dim_store(store_id),
    product_id INTEGER NOT NULL REFERENCES dim_product(product_id),
    available_qty REAL NOT NULL CHECK (available_qty >= 0),
    source_run_id TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (snapshot_date, store_id, product_id)
);

-- Audit, exception queue & anomaly tracking
CREATE TABLE IF NOT EXISTS dq_pipeline_runs (
    run_id TEXT PRIMARY KEY,
    batch_type TEXT NOT NULL CHECK (batch_type IN ('clean', 'dirty', 'uat')),
    started_at TEXT NOT NULL,
    completed_at TEXT,
    status TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED', 'WARN')),
    source_rows INTEGER NOT NULL DEFAULT 0 CHECK (source_rows >= 0),
    accepted_rows INTEGER NOT NULL DEFAULT 0 CHECK (accepted_rows >= 0),
    rejected_rows INTEGER NOT NULL DEFAULT 0 CHECK (rejected_rows >= 0),
    feed_arrival_at TEXT,
    expected_arrival_at TEXT,
    notes TEXT
);

CREATE TABLE IF NOT EXISTS dq_exception_queue (
    exception_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES dq_pipeline_runs(run_id),
    source_file TEXT NOT NULL,
    source_record_id TEXT NOT NULL,
    rule_code TEXT NOT NULL CHECK (
        rule_code IN (
            'ERR_DUP_TXN',
            'ERR_MISSING_STORE',
            'ERR_NEGATIVE_QTY',
            'ERR_UOM_MISMATCH',
            'ERR_LATE_FEED',
            'ERR_UNKNOWN_SKU'
        )
    ),
    severity TEXT NOT NULL CHECK (severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')),
    details TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'RESOLVED', 'IGNORED')),
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    resolved_at TEXT
);

CREATE TABLE IF NOT EXISTS dq_anomalies (
    anomaly_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES dq_pipeline_runs(run_id),
    store_code TEXT NOT NULL,
    metric_date TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    observed_value REAL NOT NULL,
    rolling_mean REAL,
    rolling_std REAL,
    z_score REAL,
    threshold REAL NOT NULL DEFAULT 2.5,
    status TEXT NOT NULL CHECK (status IN ('NORMAL', 'ANOMALY', 'NOT_EVALUATED')),
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_fact_pos_sales_date_store
    ON fact_pos_sales (sale_date, store_id);

CREATE INDEX IF NOT EXISTS idx_fact_shipments_date_store
    ON fact_warehouse_shipments (ship_date, store_id);

CREATE INDEX IF NOT EXISTS idx_dq_exceptions_run_rule
    ON dq_exception_queue (run_id, rule_code, status);
