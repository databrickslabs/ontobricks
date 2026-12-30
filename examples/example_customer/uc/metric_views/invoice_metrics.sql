-- UC metric view (YAML definition) over the example tables.
CREATE OR REPLACE VIEW {{CATALOG}}.{{SCHEMA}}.invoice_metrics
WITH METRICS
LANGUAGE YAML
COMMENT 'Billing metrics for customer invoices'
AS $$
version: 1.1

source: {{CATALOG}}.{{SCHEMA}}.invoice

dimensions:
  - name: invoice_status
    expr: status

  - name: issue_month
    expr: "DATE_TRUNC('MONTH', TO_DATE(issue_date))"

  - name: contract_id
    expr: contract_id

measures:
  - name: invoice_count
    expr: COUNT(1)

  - name: total_amount_ht
    expr: SUM(amount_ht)

  - name: total_amount_ttc
    expr: SUM(amount_ttc)

  - name: total_vat
    expr: SUM(vat_amount)

  - name: avg_invoice_amount
    expr: AVG(amount_ttc)
$$
