# Security policy — SmartCommerce (academic)

Status legend: **TESTED** · **IMPLEMENTED** · **STATIC_VALIDATED** · **PROPOSED**

This policy describes academic demo controls. It is not a production security certification.

## Authentication
- Airflow 3.4.1 UI on `127.0.0.1:8080` uses FAB authentication. Unauthenticated `/api/v2/dags` returned 401 (**TESTED**).
- Superset 4.1.2 serves `/login/` (**TESTED**).
- Grafana 12.4.17 anonymous access is disabled. Unauthenticated dashboard API returned 401 (**TESTED**).
- MLflow 3.18.1 `/health` is reachable on localhost; the tracking UI is a local academic service, not an internet service (**TESTED** bind).
- No SSO/OIDC configured (**PROPOSED** future).
- Host OS accounts remain the primary boundary on teammate laptops (**IMPLEMENTED** practice).

## Secrets
- `.env` gitignored and observed mode `600` (**TESTED**).
- `.env.example` placeholders only (**IMPLEMENTED**).
- No secrets in catalog JSON / SQL datasets / Grafana dashboards (**UNIT_TESTED** patterns).
- Collectors must not fetch Connect JDBC config (**IMPLEMENTED**).

## Network
- Compose host binds observed on `127.0.0.1` for 5433, 5434, 9092, 8083, 5000, 8088, 3000 (**TESTED**).
- Airflow API bound to `127.0.0.1:8080` (**TESTED**).
- No privileged containers / no Docker socket mounts in root Compose (**STATIC_VALIDATED**).
- Team LAN exposure requires separate design (**PROPOSED**).

## Data stores
- Logical DB separation (source/BI/Airflow/MLflow/Superset) in Compose (**IMPLEMENTED** files, **TESTED** locally).
- BI readers cannot SELECT `public.raw` (**TESTED** privileges).
- Reader CONNECT to the source database remains available via default CONNECT (**residual limitation**).

## Logging & artefacts
- Publishers redact DB passwords in logs (**IMPLEMENTED**).
- Catalog forbids embedding Customer ID samples (**UNIT_TESTED**).
- TLS in transit / disk encryption: **not claimed** without evidence (**PROPOSED** / unknown on teammate disks).

## Incidents
- Rotate leaked demo passwords; rebuild compromised Connect credentials; document in STATUS (**PROPOSED** runbook). Passwords were not rotated in this finalization session.

## Dependencies
- Pinned image tags (no `latest` in shared Compose services) (**STATIC_VALIDATED**).
- CVE scanning: **not executed**.
