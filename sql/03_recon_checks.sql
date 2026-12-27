-- Reference SQL reconciliation checks by run_id (parameterized in runner.py / SQLite client)
-- 1. Staging vs Warehouse row counts
SELECT
    s.run_id,
    COUNT(*) AS staging_rows,
    (SELECT COUNT(*) FROM fact_pos_sales f WHERE f.source_run_id = s.run_id) AS warehouse_rows
FROM stg_pos_sales s
GROUP BY s.run_id;

-- 2. Daily store sales reconciliation
SELECT
    f.sale_date,
    d.store_code,
    ROUND(SUM(f.sales_amount), 2) AS warehouse_sales
FROM fact_pos_sales f
JOIN dim_store d ON f.store_id = d.store_id
GROUP BY f.sale_date, d.store_code
ORDER BY f.sale_date, d.store_code;

-- 3. Exception breakdown by rule code
SELECT
    run_id,
    rule_code,
    severity,
    status,
    COUNT(*) AS exception_count
FROM dq_exception_queue
GROUP BY run_id, rule_code, severity, status
ORDER BY run_id, rule_code;
