-- Scalar UC function: churn-risk verdict for one customer.
-- Referenced by the Customer class as an OntoBricks action.
CREATE OR REPLACE FUNCTION {{CATALOG}}.{{SCHEMA}}.customer_churn_risk(
    p_customer_id STRING COMMENT 'Customer ID, e.g. CUST0000094'
)
RETURNS STRING
COMMENT 'Recompute the churn-risk score for one customer from unpaid invoices, open claims and call satisfaction. Returns a rated verdict with the contributing factors.'
DETERMINISTIC
READS SQL DATA
RETURN
((
    WITH billing AS (
        SELECT
            COUNT_IF(i.status = 'overdue')                                      AS overdue_count,
            COALESCE(SUM(CASE WHEN i.status = 'overdue' THEN i.amount_ttc END), 0) AS overdue_amount
        FROM {{CATALOG}}.{{SCHEMA}}.contract ct
        JOIN {{CATALOG}}.{{SCHEMA}}.invoice  i ON i.contract_id = ct.contract_id
        WHERE ct.customer_id = p_customer_id
    ),
    claims AS (
        SELECT
            COUNT_IF(status IN ('open', 'in_progress', 'escalated')) AS open_claims,
            COUNT_IF(status = 'escalated')                           AS escalated_claims
        FROM {{CATALOG}}.{{SCHEMA}}.claim
        WHERE customer_id = p_customer_id
    ),
    calls AS (
        SELECT AVG(CAST(satisfaction_score AS DOUBLE)) AS avg_satisfaction
        FROM {{CATALOG}}.{{SCHEMA}}.call
        WHERE customer_id = p_customer_id
    ),
    scored AS (
        SELECT
            b.overdue_count, b.overdue_amount,
            c.open_claims, c.escalated_claims,
            k.avg_satisfaction,
            LEAST(100,
                  b.overdue_count   * 12
                + c.open_claims     * 10
                + c.escalated_claims * 15
                + CASE WHEN k.avg_satisfaction IS NULL THEN 0
                       WHEN k.avg_satisfaction < 2.0 THEN 25
                       WHEN k.avg_satisfaction < 3.0 THEN 12
                       ELSE 0 END
            ) AS score
        FROM billing b, claims c, calls k
    )
    SELECT
        CASE WHEN score >= 60 THEN 'HIGH'
             WHEN score >= 30 THEN 'MEDIUM'
             ELSE 'LOW' END
        || ' risk (score ' || CAST(score AS STRING) || '/100) — '
        || CAST(overdue_count AS STRING) || ' overdue invoice(s) worth '
        || CAST(ROUND(overdue_amount, 2) AS STRING) || ', '
        || CAST(open_claims AS STRING) || ' open claim(s)'
        || CASE WHEN escalated_claims > 0
                THEN ' (' || CAST(escalated_claims AS STRING) || ' escalated)'
                ELSE '' END
        || ', avg call satisfaction '
        || COALESCE(CAST(ROUND(avg_satisfaction, 1) AS STRING), 'n/a') || '/5'
    FROM scored
))
