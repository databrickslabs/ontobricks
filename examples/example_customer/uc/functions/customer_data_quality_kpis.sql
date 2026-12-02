-- Table UC function: per-customer data-quality KPIs (one row).
-- Referenced by the Customer class as an OntoBricks virtual attribute.
CREATE OR REPLACE FUNCTION {{CATALOG}}.{{SCHEMA}}.customer_data_quality_kpis(
    p_customer_id STRING COMMENT 'Customer ID of the entity to evaluate'
)
RETURNS TABLE (
    profile_completeness_pct DECIMAL(5,2) COMMENT 'Share of key profile fields that are populated (0-100)',
    missing_profile_fields INT COMMENT 'Count of empty profile fields among the 9 identity/contact fields',
    contact_valid_flag BOOLEAN COMMENT 'True when email matches a simple RFC pattern and phone has at least 6 digits',
    invoice_amount_mismatch_count INT COMMENT 'Invoices where amount_ttc does not equal amount_ht + vat_amount',
    paid_without_payment_count INT COMMENT 'Invoices marked paid that have no completed payment row',
    unvalidated_reading_pct DECIMAL(5,2) COMMENT 'Share of meter readings not marked validated (null if the customer has no readings)',
    stale_meter_count INT COMMENT 'Meters with no reading in the last 90 days (or never read)',
    orphan_claim_count INT COMMENT 'Claims whose contract_id is not a contract of this customer',
    overall_dq_score DECIMAL(5,2) COMMENT 'Weighted 0-100 score across completeness, contact, invoices, meters and claims',
    dq_grade STRING COMMENT 'Letter grade derived from overall_dq_score: A (>=85), B (>=70), C (>=50), D'
)
COMMENT 'Per-customer data-quality KPIs (profile completeness, contact validity, invoice consistency, meter freshness, referential integrity). One row, always current — intended as an OntoBricks virtual attribute on the Customer class.'
DETERMINISTIC
READS SQL DATA
RETURN
WITH profile AS (
    SELECT
        CAST(
            (
                IF(NULLIF(TRIM(first_name), '') IS NULL, 0, 1)
              + IF(NULLIF(TRIM(last_name), '') IS NULL, 0, 1)
              + IF(NULLIF(TRIM(email), '') IS NULL, 0, 1)
              + IF(NULLIF(TRIM(phone), '') IS NULL, 0, 1)
              + IF(NULLIF(TRIM(street_address), '') IS NULL, 0, 1)
              + IF(NULLIF(TRIM(city), '') IS NULL, 0, 1)
              + IF(NULLIF(TRIM(postal_code), '') IS NULL, 0, 1)
              + IF(NULLIF(TRIM(date_of_birth), '') IS NULL, 0, 1)
              + IF(NULLIF(TRIM(segment), '') IS NULL, 0, 1)
            ) * 100.0 / 9 AS DECIMAL(5, 2)
        ) AS profile_completeness_pct,
        CAST(
            (
                IF(NULLIF(TRIM(first_name), '') IS NULL, 1, 0)
              + IF(NULLIF(TRIM(last_name), '') IS NULL, 1, 0)
              + IF(NULLIF(TRIM(email), '') IS NULL, 1, 0)
              + IF(NULLIF(TRIM(phone), '') IS NULL, 1, 0)
              + IF(NULLIF(TRIM(street_address), '') IS NULL, 1, 0)
              + IF(NULLIF(TRIM(city), '') IS NULL, 1, 0)
              + IF(NULLIF(TRIM(postal_code), '') IS NULL, 1, 0)
              + IF(NULLIF(TRIM(date_of_birth), '') IS NULL, 1, 0)
              + IF(NULLIF(TRIM(segment), '') IS NULL, 1, 0)
            ) AS INT
        ) AS missing_profile_fields,
        (
            email RLIKE '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$'
            AND phone RLIKE '[0-9]{6,}'
        ) AS contact_valid_flag
    FROM {{CATALOG}}.{{SCHEMA}}.customer
    WHERE customer_id = p_customer_id
),
invoices AS (
    SELECT
        CAST(COUNT_IF(
            i.amount_ttc IS NOT NULL
            AND i.amount_ht IS NOT NULL
            AND i.vat_amount IS NOT NULL
            AND ABS(i.amount_ttc - (i.amount_ht + i.vat_amount)) > 0.05
        ) AS INT) AS invoice_amount_mismatch_count,
        CAST(COUNT_IF(
            LOWER(i.status) = 'paid'
            AND p.payment_id IS NULL
        ) AS INT) AS paid_without_payment_count
    FROM {{CATALOG}}.{{SCHEMA}}.contract c
    JOIN {{CATALOG}}.{{SCHEMA}}.invoice i ON i.contract_id = c.contract_id
    LEFT JOIN (
        SELECT invoice_id, MIN(payment_id) AS payment_id
        FROM {{CATALOG}}.{{SCHEMA}}.payment
        WHERE LOWER(COALESCE(status, 'completed')) IN ('completed', 'success', 'paid', 'settled')
        GROUP BY invoice_id
    ) p ON p.invoice_id = i.invoice_id
    WHERE c.customer_id = p_customer_id
),
meters AS (
    SELECT
        CAST(
            CASE
                WHEN COUNT(r.reading_id) = 0 THEN NULL
                ELSE COUNT_IF(LOWER(COALESCE(r.validated, 'false')) NOT IN ('true', '1', 'yes', 'y'))
                     * 100.0 / COUNT(r.reading_id)
            END AS DECIMAL(5, 2)
        ) AS unvalidated_reading_pct,
        CAST(COUNT(DISTINCT CASE
            WHEN m.meter_id IS NOT NULL
             AND (
                 last_r.last_reading_date IS NULL
                 OR TRY_CAST(last_r.last_reading_date AS DATE) < DATE_ADD(CURRENT_DATE(), -90)
             )
            THEN m.meter_id
        END) AS INT) AS stale_meter_count
    FROM {{CATALOG}}.{{SCHEMA}}.contract c
    LEFT JOIN {{CATALOG}}.{{SCHEMA}}.meter m
        ON m.contract_id = c.contract_id
    LEFT JOIN {{CATALOG}}.{{SCHEMA}}.meter_reading r
        ON r.meter_id = m.meter_id
    LEFT JOIN (
        SELECT meter_id, MAX(reading_date) AS last_reading_date
        FROM {{CATALOG}}.{{SCHEMA}}.meter_reading
        GROUP BY meter_id
    ) last_r ON last_r.meter_id = m.meter_id
    WHERE c.customer_id = p_customer_id
),
claims AS (
    SELECT
        CAST(COUNT_IF(
            cl.contract_id IS NOT NULL
            AND NOT EXISTS (
                SELECT 1
                FROM {{CATALOG}}.{{SCHEMA}}.contract cx
                WHERE cx.contract_id = cl.contract_id
                  AND cx.customer_id = p_customer_id
            )
        ) AS INT) AS orphan_claim_count
    FROM {{CATALOG}}.{{SCHEMA}}.claim cl
    WHERE cl.customer_id = p_customer_id
)
SELECT
    COALESCE(p.profile_completeness_pct, CAST(0 AS DECIMAL(5, 2))),
    COALESCE(p.missing_profile_fields, 9),
    COALESCE(p.contact_valid_flag, FALSE),
    COALESCE(i.invoice_amount_mismatch_count, 0),
    COALESCE(i.paid_without_payment_count, 0),
    m.unvalidated_reading_pct,
    COALESCE(m.stale_meter_count, 0),
    COALESCE(cl.orphan_claim_count, 0),
    CAST(
        GREATEST(
            0,
            LEAST(
                100,
                COALESCE(p.profile_completeness_pct, 0) * 0.40
              + IF(COALESCE(p.contact_valid_flag, FALSE), 15, 0)
              + IF(COALESCE(i.invoice_amount_mismatch_count, 0) = 0, 15, 0)
              + IF(COALESCE(i.paid_without_payment_count, 0) = 0, 10, 0)
              + IF(COALESCE(m.unvalidated_reading_pct, 0) <= 10, 10, 0)
              + IF(COALESCE(m.stale_meter_count, 0) = 0, 5, 0)
              + IF(COALESCE(cl.orphan_claim_count, 0) = 0, 5, 0)
            )
        ) AS DECIMAL(5, 2)
    ),
    CASE
        WHEN COALESCE(p.profile_completeness_pct, 0) * 0.40
           + IF(COALESCE(p.contact_valid_flag, FALSE), 15, 0)
           + IF(COALESCE(i.invoice_amount_mismatch_count, 0) = 0, 15, 0)
           + IF(COALESCE(i.paid_without_payment_count, 0) = 0, 10, 0)
           + IF(COALESCE(m.unvalidated_reading_pct, 0) <= 10, 10, 0)
           + IF(COALESCE(m.stale_meter_count, 0) = 0, 5, 0)
           + IF(COALESCE(cl.orphan_claim_count, 0) = 0, 5, 0) >= 85 THEN 'A'
        WHEN COALESCE(p.profile_completeness_pct, 0) * 0.40
           + IF(COALESCE(p.contact_valid_flag, FALSE), 15, 0)
           + IF(COALESCE(i.invoice_amount_mismatch_count, 0) = 0, 15, 0)
           + IF(COALESCE(i.paid_without_payment_count, 0) = 0, 10, 0)
           + IF(COALESCE(m.unvalidated_reading_pct, 0) <= 10, 10, 0)
           + IF(COALESCE(m.stale_meter_count, 0) = 0, 5, 0)
           + IF(COALESCE(cl.orphan_claim_count, 0) = 0, 5, 0) >= 70 THEN 'B'
        WHEN COALESCE(p.profile_completeness_pct, 0) * 0.40
           + IF(COALESCE(p.contact_valid_flag, FALSE), 15, 0)
           + IF(COALESCE(i.invoice_amount_mismatch_count, 0) = 0, 15, 0)
           + IF(COALESCE(i.paid_without_payment_count, 0) = 0, 10, 0)
           + IF(COALESCE(m.unvalidated_reading_pct, 0) <= 10, 10, 0)
           + IF(COALESCE(m.stale_meter_count, 0) = 0, 5, 0)
           + IF(COALESCE(cl.orphan_claim_count, 0) = 0, 5, 0) >= 50 THEN 'C'
        ELSE 'D'
    END
FROM profile p, invoices i, meters m, claims cl
