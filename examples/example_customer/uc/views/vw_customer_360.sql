-- Customer 360 flat view over the example tables.
CREATE OR REPLACE VIEW {{CATALOG}}.{{SCHEMA}}.vw_customer_360 AS
SELECT
    c.customer_id, c.first_name, c.last_name, c.email, c.phone,
    c.city, c.segment, c.loyalty_points, c.is_active,
    COUNT(DISTINCT ct.contract_id) AS contract_count,
    COUNT(DISTINCT m.meter_id) AS meter_count,
    COUNT(DISTINCT i.invoice_id) AS invoice_count,
    SUM(i.amount_ttc) AS total_invoiced,
    COUNT(DISTINCT cl.call_id) AS call_count,
    COUNT(DISTINCT clm.claim_id) AS claim_count
FROM {{CATALOG}}.{{SCHEMA}}.customer c
LEFT JOIN {{CATALOG}}.{{SCHEMA}}.contract ct ON c.customer_id = ct.customer_id
LEFT JOIN {{CATALOG}}.{{SCHEMA}}.meter m ON ct.contract_id = m.contract_id
LEFT JOIN {{CATALOG}}.{{SCHEMA}}.invoice i ON ct.contract_id = i.contract_id
LEFT JOIN {{CATALOG}}.{{SCHEMA}}.call cl ON c.customer_id = cl.customer_id
LEFT JOIN {{CATALOG}}.{{SCHEMA}}.claim clm ON c.customer_id = clm.customer_id
GROUP BY c.customer_id, c.first_name, c.last_name, c.email,
         c.phone, c.city, c.segment, c.loyalty_points, c.is_active
