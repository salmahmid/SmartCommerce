# Alerting provisioning

Grafana 11.2.0 supports YAML alert provisioning (`apiVersion: 1`, `groups:` …).

SmartCommerce alert **thresholds and semantics** live in:

`mlops/monitoring/grafana/alerts/proposed_alert_rules.md`

That document is **marked non-importable**. Do not place placeholder `data:` blocks here that pretend to be production rules.

After a live Grafana + PostgreSQL validation:

1. Build each alert from the validated SQL panel.
2. Export the rule group from Grafana.
3. Commit the exported YAML under this directory with status RUNTIME VALIDATED.
