-- Synapse Serverless SQL: Query Gold Delta tables on ADLS Gen2 directly
-- No data movement needed

-- 1. Failure analytics overview
SELECT
    machine_type,
    event_hour,
    avg_rpm,
    avg_torque,
    max_tool_wear,
    total_failures,
    total_readings,
    ROUND(CAST(total_failures AS FLOAT) / NULLIF(total_readings, 0) * 100, 2) AS failure_rate_pct,
    high_risk_ratio
FROM OPENROWSET(
    BULK 'https://<storage_account>.dfs.core.windows.net/<container>/gold/failure_analytics/',
    FORMAT = 'DELTA'
) AS gold_data
ORDER BY failure_rate_pct DESC;

-- 2. Top 10 highest risk hours
SELECT TOP 10
    machine_type,
    event_hour,
    total_failures,
    ROUND(high_risk_ratio * 100, 1) AS high_risk_pct
FROM OPENROWSET(
    BULK 'https://<storage_account>.dfs.core.windows.net/<container>/gold/failure_analytics/',
    FORMAT = 'DELTA'
) AS t
ORDER BY total_failures DESC;

-- 3. Machine type failure distribution
SELECT
    machine_type,
    SUM(total_failures) AS total_failures,
    SUM(total_readings) AS total_readings,
    ROUND(SUM(CAST(total_failures AS FLOAT)) / NULLIF(SUM(total_readings), 0) * 100, 2) AS overall_failure_pct
FROM OPENROWSET(
    BULK 'https://<storage_account>.dfs.core.windows.net/<container>/gold/failure_analytics/',
    FORMAT = 'DELTA'
) AS t
GROUP BY machine_type;