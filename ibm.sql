WITH status_summary AS (
    SELECT
        status,
        COUNT(*) AS total_transactions,
        CAST(SUM(amount) AS DECIMAL(18,2)) AS total_amount
    FROM transactions
    GROUP BY status
),

reason_summary AS (
    SELECT
        COALESCE(failure_reason, 'Unknown') AS reason,
        COUNT(*) AS occurrences
    FROM transactions
    WHERE status = 'failure'
    GROUP BY COALESCE(failure_reason, 'Unknown')
),

reason_aggregation AS (
    SELECT
        GROUP_CONCAT(
            reason
            ORDER BY occurrences DESC, reason ASC
            SEPARATOR ', '
        ) AS failure_reasons
    FROM reason_summary
)

SELECT
    s.status,
    s.total_transactions,
    s.total_amount,
    CASE
        WHEN s.status = 'success' THEN 'N/A'
        ELSE r.failure_reasons
    END AS failure_reasons
FROM status_summary s
CROSS JOIN reason_aggregation r
ORDER BY s.status ASC;