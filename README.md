# Azure Healthcare Claims Lakehouse

A senior-level data engineering portfolio project for an Azure Data Engineer profile. It demonstrates a CDC-aware healthcare claims pipeline with immutable landing, Bronze/Silver/Gold processing, PySpark/Delta Lake transformation logic, effective-dated provider history, data-quality quarantine, and reconciliation.

> **Portfolio scope:** the local reference pipeline and its tests are executable without an Azure subscription. `jobs/databricks_claims_lakehouse.py`, the ADF pipeline definition, and Terraform describe the cloud deployment path; they have not been deployed to a live Azure tenant. All included data is synthetic and contains no PHI.

## Architecture

![Claims lakehouse architecture](screenshots/claims_architecture.png)

1. **Ingestion:** parameterized ADF Copy activity pattern lands claims, member, and provider-change feeds in ADLS Gen2.
2. **Bronze:** immutable source events are retained with run metadata for traceability and replay.
3. **Silver:** PySpark applies event-key deduplication, latest-version selection, type casting, member/provider referential checks, and quarantine routing.
4. **Dimensions:** provider history is modeled as SCD Type 2 using effective dates; claims resolve provider specialty as of service date.
5. **Gold:** curated claim facts and monthly provider-specialty/plan aggregates support downstream reporting.
6. **Controls:** run-level metrics reconcile current claims to accepted plus quarantined rows.

## Repository layout

```text
azure-claims-lakehouse/
├── data/input/                 # Synthetic claims, members, and provider changes
├── data/lakehouse/             # Generated local Bronze/Silver/Gold outputs
├── src/claims_lakehouse/       # Standard-library local reference implementation
├── tests/                      # Automated behavior and reconciliation tests
├── jobs/                       # Azure Databricks PySpark/Delta Lake job
├── infra/adf/                  # Parameterized ADF pipeline template
├── infra/terraform/             # ADLS Gen2, Key Vault, ADF, Databricks foundations
└── screenshots/                # Architecture and verified run-result images
```

## Requirements

- Python 3.10 or newer
- Git
- Optional for cloud execution: Azure CLI, Terraform 1.5+, an Azure subscription, Azure Data Factory, and Azure Databricks Runtime with Delta Lake

The local pipeline uses only the Python standard library. `pytest` is needed only to run the test suite.

## Run locally (Windows Command Prompt)

Open Command Prompt in the repository folder:

```bat
cd azure-claims-lakehouse
py -m venv .venv
.venv\Scripts\activate
py -m pip install -e ".[test]"
py -m claims_lakehouse --run-id demo-2026-12-01
py -m pytest -q
```

Without installing the package, the local pipeline can also be run with:

```bat
set PYTHONPATH=src
py -m claims_lakehouse --run-id demo-2026-12-01
py -m pytest -q
```

Expected test result: **4 passed**. The CLI prints a JSON run summary and writes results under `data/lakehouse/run_id=demo-2026-12-01/`.

![Verified local execution summary](screenshots/claims_run_result.png)

## Verified fixture results

The bundled fixture contains nine physical claim rows, including an exact duplicate event and a prior version of a claim. The local pipeline verifies:

| Control / output | Test result |
|---|---:|
| Source rows | 9 |
| Duplicate claim events removed | 1 |
| Superseded claim versions | 1 |
| Current claim states evaluated | 7 |
| Accepted current claims | 4 |
| Quarantined current claims | 3 |
| Gold claim fact rows | 4 |
| Gold monthly aggregate rows | 4 |
| Reconciliation | Passed |

The three quarantined fixture rows exercise an unknown member, a non-positive claim amount, and a provider that is not effective on the service date. The historical provider test confirms that a December 2024 claim resolves to the prior `PRIMARY_CARE` specialty even though the provider later changes to `CARDIOLOGY`.

These are deterministic **synthetic-fixture test results**, not production throughput or business savings claims.

## Data contracts and processing rules

- `claims.csv`: `claim_id`, `claim_version`, `member_id`, `provider_id`, `service_date`, `claim_amount`, `claim_status`, `updated_at`.
- `members.csv`: `member_id`, `member_name`, `plan_type`, `region`, `updated_at`.
- `provider_changes.csv`: `provider_id`, `provider_name`, `specialty`, `effective_at`, `source_version`.
- Event identity is `(claim_id, claim_version)`; current-state selection orders by `claim_version`, then `updated_at`.
- Valid claim statuses are `APPROVED`, `DENIED`, and `PENDING`; amounts must be positive; the member and service-date-effective provider must exist.
- Reconciliation rule: `current_claims_evaluated = accepted_claims + quarantined_claims`.

See [`docs/data_contract.md`](docs/data_contract.md) and [`docs/runbook.md`](docs/runbook.md) for operational details.

## Cloud deployment path

1. Authenticate with `az login` and select the intended subscription.
2. Review naming, region, tags, storage redundancy, and governance settings in `infra/terraform/`.
3. From `infra/terraform/`, run `terraform init`, `terraform plan`, and (only after reviewing cost and permissions) `terraform apply`.
4. Configure ADF linked services and datasets for the source systems and ADLS Gen2. The included pipeline JSON is a parameterized activity template; linked-service and dataset resources are deliberately environment-specific.
5. Upload the Databricks job file or import it into a workspace, configure the `input_root`, `lakehouse_root`, and `run_id` parameters, and create a job with a managed identity/service principal that has least-privilege access to the relevant containers.
6. Configure ADF orchestration, retries, alert routing, and a run-level reconciliation gate before promoting the job.

**Security design notes:** keep containers private, use managed identities and RBAC, store credentials in Key Vault, enable storage versioning, use private networking where required, and avoid placing member-level data in logs. The Terraform is a foundation, not a complete HIPAA compliance implementation; add organization-specific private endpoints, diagnostic settings, policy controls, key management, retention, and access reviews before handling regulated data.

## Resume-ready project entry (use only after reviewing the code)

**Healthcare Claims Medallion Lakehouse | Azure Data Factory, ADLS Gen2, Azure Databricks, PySpark, Delta Lake, SQL, Terraform**

- Built a CDC-aware claims lakehouse with ADF landing, PySpark transformations, Delta medallion layers, and effective-dated provider dimensions; automated version selection and reproducible batch processing.
- Implemented referential and financial data-quality checks with quarantine and source-to-target reconciliation; tests classified seven current claims into four accepted and three rejected records.
- Modeled claim facts and monthly provider/plan aggregates with service-date SCD2 resolution; four automated tests verified historical joins, duplicate handling, repeat-run idempotency, and 100% fixture reconciliation.

The counts above are tied to the checked-in synthetic fixture. Do not describe the Azure resources as production deployments unless you deploy and validate them yourself.
