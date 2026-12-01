# Operational runbook

## Local run

```bat
set PYTHONPATH=src
py -m claims_lakehouse --run-id <unique-run-id>
py -m pytest -q
```

## Output locations

- `bronze/claims/events.jsonl`: immutable raw feed for the run.
- `silver/claims_current.jsonl`: latest valid state per claim.
- `silver/quarantine.jsonl`: latest invalid claim states and reason codes.
- `silver/provider_scd2.jsonl`: effective-dated provider history.
- `gold/claim_fact.jsonl`: validated, enriched claims.
- `gold/monthly_provider_plan_summary.jsonl`: monthly reporting aggregate.
- `audit/reconciliation.json`: run counters and reconciliation status.

## Failure triage

1. Inspect `audit/reconciliation.json` and confirm `reconciliation_passed`.
2. Group `quarantine_reasons` to distinguish source contract breaks from reference-data gaps.
3. Confirm source version ordering and timestamp formats with upstream owners.
4. For a corrected source extract, rerun with a new `run_id`; the same `run_id` is deterministic and overwritten by the local reference pipeline.
5. In the cloud implementation, retain raw Bronze data and write a new audited run; do not manually delete a production Delta table to force a rerun.

## Production readiness checklist

Set explicit schemas, add schema evolution policy, configure ADF retry/timeout/alert policy, use managed identity and least privilege, enable diagnostic logs, establish SLA and freshness monitors, test backfills, validate Delta `MERGE` concurrency, and add PII retention/access review controls.
