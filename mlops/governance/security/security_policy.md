# Security policy — SmartCommerce (academic)

Status legend: **IMPLEMENTED** · **STATIC_VALIDATED** · **PROPOSED**

## Authentication
- Local Docker service admins via env passwords (**PROPOSED** pins; not runtime-proven).
- No SSO/OIDC configured (**PROPOSED** future).
- Host OS accounts remain the primary boundary on teammate laptops (**IMPLEMENTED** practice).

## Secrets
- `.env` gitignored; `.env.example` placeholders only (**IMPLEMENTED**).
- No secrets in catalog JSON / SQL datasets / Grafana dashboards (**UNIT_TESTED** patterns).
- Collectors must not fetch Connect JDBC config (**IMPLEMENTED** in streaming collector).

## Network
- Compose host binds default to `127.0.0.1` (**STATIC_VALIDATED**).
- No privileged containers / no Docker socket mounts in root Compose (**STATIC_VALIDATED**).
- Team LAN exposure requires separate design (**PROPOSED**).

## Data stores
- Logical DB separation (source/BI/Airflow/MLflow/Superset) in Compose (**IMPLEMENTED** files).
- BI readers must not access `public.raw` (**PROPOSED** grants).

## Logging & artefacts
- Publishers redact DB passwords in logs (**IMPLEMENTED**).
- Catalog forbids embedding Customer ID samples (**UNIT_TESTED**).
- TLS in transit / disk encryption: **not claimed** without evidence (**PROPOSED** / unknown on teammate disks).

## Incidents
- Rotate leaked demo passwords; rebuild compromised Connect credentials; document in STATUS (**PROPOSED** runbook).

## Dependencies
- Pinned image tags (no `latest` in shared Compose services) (**STATIC_VALIDATED**).
- CVE scanning: **not executed** this session.
