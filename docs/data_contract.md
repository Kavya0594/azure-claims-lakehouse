# Data contract and quality rules

## Source grain

| Feed | Grain | Business key | Change strategy |
|---|---|---|---|
| Claims | One event per claim version | `claim_id + claim_version` | Deduplicate event key, then select latest version per claim |
| Members | One member record | `member_id` | Snapshot in the demo; replace with CDC/SCD handling when the source supplies change events |
| Provider changes | One effective-dated provider version | `provider_id + effective_at + source_version` | Build SCD Type 2 valid-from/valid-to windows |

## Validation

Claims must contain all required identifiers, an ISO service date, a positive numeric amount, an allowed status, a known member, and a provider version effective on the service date. Invalid latest claim states are written to `silver/quarantine.jsonl` with explicit reason codes.

## Reconciliation

The pipeline enforces:

`current_claims_evaluated = accepted_claims + quarantined_claims`

An unsuccessful reconciliation raises an exception before the run is treated as successful. The audit JSON includes all counters and the rule used.

## Cloud migration notes

The Databricks job uses Delta Lake and Spark SQL expressions for distributed execution. Before production use, define an explicit schema registry/versioning policy, source-specific CDC watermarks, data retention, PII classification, access controls, and a backfill/replay contract with source owners.
