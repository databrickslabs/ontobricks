-- UC metric view (YAML definition) over the example tables.
CREATE OR REPLACE VIEW {{CATALOG}}.{{SCHEMA}}.call_metrics
WITH METRICS
LANGUAGE YAML
COMMENT 'Customer call center performance metrics'
AS $$
version: 1.1

source: {{CATALOG}}.{{SCHEMA}}.call

dimensions:
  - name: call_reason
    expr: reason

  - name: call_status
    expr: status

  - name: agent_id
    expr: agent_id

measures:
  - name: call_count
    expr: COUNT(1)

  - name: avg_duration_seconds
    expr: AVG(duration_seconds)

  - name: avg_satisfaction
    expr: AVG(satisfaction_score)

  - name: total_duration_seconds
    expr: SUM(duration_seconds)
$$
