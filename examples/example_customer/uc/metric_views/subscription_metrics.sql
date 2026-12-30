-- UC metric view (YAML definition) over the example tables.
CREATE OR REPLACE VIEW {{CATALOG}}.{{SCHEMA}}.subscription_metrics
WITH METRICS
LANGUAGE YAML
COMMENT 'Subscription plan pricing and distribution metrics'
AS $$
version: 1.1

source: {{CATALOG}}.{{SCHEMA}}.subscription

dimensions:
  - name: plan_type
    expr: plan_type

  - name: green_energy
    expr: green_energy

  - name: subscription_status
    expr: status

measures:
  - name: subscription_count
    expr: COUNT(1)

  - name: avg_standing_charge
    expr: AVG(standing_charge)

  - name: avg_discount
    expr: AVG(discount_percentage)

  - name: avg_price_per_kwh
    expr: AVG(price_per_kwh)
$$
