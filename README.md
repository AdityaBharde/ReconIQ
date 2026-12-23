# ReconIQ

## Recruiter demo

See [the verified portfolio](portfolio/README.md) for the scheduled Kafka-to-Delta reconciliation report and deployment instructions.

See [Dashboard, identity and CI setup](docs/OPERATIONS.md). API requests require a signed access token, including requests from Swagger UI.

Synthetic financial reconciliation and reporting for a single workstation. PySpark performs ETL and three-way matching. Airflow orchestrates daily batches. DuckDB stores local state, evidence and drafts. PostgreSQL stores approved reporting snapshots. The rules are illustrative and do not implement an official RBI submission.

```mermaid
flowchart LR
    A[Airflow daily logical date] --> B[Three CSV or Parquet inputs]
    B --> C[Spark raw Parquet]
    C --> D[Spark standardized Parquet]
    D --> E[Quarantine by rule]
    D --> F[Spark SQL reconciliation]
    F --> G[Curated Parquet]
    G --> H[DuckDB versioned draft]
    H --> I[Review then approval]
    I --> J[PostgreSQL dimensional warehouse]
    I --> K[CSV and exception summary]
    J --> L[FastAPI reports and lineage]
    E --> M[Evidence lookup and optional Ollama ranking]
```

## Repository layout

| Directory | Responsibility |
|---|---|
| [reconiq/data](reconiq/data/) | Synthetic inputs and deterministic demo fixtures |
| [reconiq/pipeline](reconiq/pipeline/) | Spark ETL, reconciliation CLI, scheduled processing and label checks |
| [reconiq/storage](reconiq/storage/) | PostgreSQL publication and balance verification |
| [reconiq/security](reconiq/security/) | CLI identities, token verification and role checks |
| [reconiq/web](reconiq/web/) | FastAPI and Streamlit dashboard |
| [dags](dags/) and [docker](docker/) | Airflow orchestration and container image |
| [sql](sql/) | Spark, DuckDB, PostgreSQL and Oracle SQL |
| [tests](tests/) and [scripts](scripts/) | Automated checks and PowerShell runners |
| [benchmarks](benchmarks/) | Benchmark program and measured results |
| [docs](docs/) | Operations, bugs and test evidence |

Run Python modules from the repository root using `python -m`. Runtime files live under the working directory's `work/` folder and stay out of Git.

## Reproduce on Windows

Use PowerShell 7, Python 3.12, Docker Desktop with Linux x86-64 containers and an available localhost port 55439. Tests used Docker with approximately 8 GB allocated. The combined image copies Java and PySpark from Apache Spark 3.5.5 into Airflow 2.10.5. No host Spark or Hadoop setup is required.

```powershell
# From the project root
.\scripts/run_checks.ps1
```

The script creates a virtual environment and a local .env if absent, downloads a Linux wheel into wheels/, builds the container, starts the dedicated PostgreSQL service, executes the Spark tests and corruption test, loads the deterministic sample and runs the same Airflow date twice. It then reviews and publishes the two generated test batches with disposable test identities. It checks exact currency totals, fact counts, lineage, report filters, approval history and export contents. Use a clean checkout with a fresh Compose volume for an independent reproduction. Preserve .env if keeping the existing PostgreSQL volume. A different local draft with the same batch and revision is deliberately rejected.

```powershell
# Optional checks after installing Ollama and pulling the named local model
$env:OLLAMA_MODEL='smollm2:135m'
.\scripts/run_checks.ps1 -Benchmark -Oracle -Model
```

-Benchmark uses temporary container storage and copies JSON results to work/spark-demo/work. -Oracle runs scripts/test_oracle.ps1 in a disposable Oracle Free container using an isolated schema. -Model calls only local Ollama. The optional components were tested individually. The runner does not keep a scheduler running. For continuous local scheduling run docker compose --profile etl up -d pipeline after the build. Stop it before other writers with docker compose stop pipeline. Airflow uses SQLite for local orchestration metadata.

## Inspect the existing demo

```powershell
$root=$PWD.Path
$env:WAREHOUSE_PASSWORD=(Get-Content .env | Where-Object { $_.StartsWith('WAREHOUSE_PASSWORD=') }).Substring(19)
docker compose up -d --wait warehouse
$env:PYTHONPATH=$root
Set-Location work\spark-demo
& "$root\.venv\Scripts\python.exe" -m reconiq.pipeline.recon status daily20250115
& "$root\.venv\Scripts\python.exe" -m uvicorn reconiq.web.api:app --app-dir $root --host 127.0.0.1 --port 8000
```

Open http://127.0.0.1:8000/docs. Stop the API with Ctrl+C before writing to the local state. Return to the project root before Compose commands.

| Endpoint | Verification |
|---|---|
| /batches/daily20250115 | Counts, duration, rejections, classifications and audit events |
| /reports/daily20250115/1/aggregate?period=month&by_category=false | Currency-separated totals from approved snapshots |
| /reports/daily20250115/1/exceptions | Payment classifications and rejected rows by source |
| /reports/spark100000/1?day=2026-01-14&currency=INR | Daily totals filtered by date and currency |
| /reports/spark100000/1/lineage/13 | ID 13 contributes INR 1.13, with v1 rules and all source checksums |
| /assistant/spark100000/11 | INR 1.12 ledger against INR 1.11 in each other source. Investigation only |
| /assistant/spark100000/13 | No exception evidence, so the assistant abstains |

## Run a separate interactive batch

The service maker can draft only through reconiq/pipeline/scheduled.py. For manual use, run the following in the root after building. Choose distinct identities named maker and checker and unique passwords of at least 12 characters. Run reconiq/security/identity.py once per workspace. Passwords are prompted and stored as salted scrypt digests. Review and approval remain outside the DAG.

```powershell
docker compose run --rm pipeline 'python -m reconiq.security.identity'
docker compose run --rm pipeline 'python -m reconiq.data.generate work/input/manual 1000 && python -m reconiq.pipeline.recon run manual work/input/manual maker'
docker compose run --rm pipeline 'python -m reconiq.pipeline.recon explain manual 11'
docker compose run --rm pipeline 'python -m reconiq.pipeline.recon review manual 1 checker'
docker compose run --rm pipeline 'python -m reconiq.pipeline.recon approve manual 1 checker'
docker compose run --rm pipeline 'python -m reconiq.pipeline.recon export manual 1'
```

Publish with the host virtual environment from work/spark-demo using the root and WAREHOUSE_PASSWORD settings above. Run & "$root\.venv\Scripts\python.exe" -m reconiq.storage.warehouse manual 1. Use python -m reconiq.pipeline.recon revise manual maker inside the pipeline container to draft a separate revision. Changes to source bytes require a new batch ID.

## Design and rule catalogue

- Inputs are transactions, settlements and ledger. Supply one .csv or .parquet file per source with id, account, day, category, currency and amount. Use ISO business dates. reconiq/data/generate.py produces a deterministic error fixture. reconiq/data/simulate.py produces labeled, seeded payments from synthetic distributions. Airflow uses its logical date for both sampling and the business date.
- sql/schema.sql tracks batches, engines, SHA-256 manifests, arrival times, accounts, dates, reports and transitions. Spark reads the inputs and writes raw, standardized and curated Parquet under work/layers/BATCH within the mounted workspace. sql/spark.sql standardizes amounts as DECIMAL(18,2) and counts duplicate keys with a window function.
- Rules apply in order. REQUIRED checks blank fields. DATE checks conversion. FORMAT checks numeric syntax and at most two decimal places. CURRENCY permits INR or USD. LIMIT accepts positive values up to 10,000,000. ACCOUNT accepts A0 through A99. DUPLICATE rejects repeated source IDs. Only valid rows become source facts.
- Reconciliation groups by batch and ID. A validation failure takes priority over missing sources, differences in date, account, currency or category, and amount mismatches. Only OK groups contribute to totals. Raw records, rules and results remain available for investigation. No matching across currencies.
- The manifest commits before transformation. Failed database writes roll back. A retry with unchanged files replaces incomplete Parquet and regenerates local state. Replaying completed input skips processing. Local alerts go to work/alerts.jsonl. Airflow retries twice with a 30-second interval.
- Approval order is draft, reviewed, approved. The checker must differ from the maker. sql/warehouse.sql defines account and date dimensions, source-specific views over fact_payment, items, rejects, summary, events and source lineage. reconiq/storage/warehouse.py verifies snapshots against both the curated rows and a separate three-way join before committing. PostgreSQL triggers reject ordinary updates and deletions.
- reconiq/web/api.py retrieves recorded rules, batch metadata and rows. Optional local Ollama selects an index from recorded explanations. No generated text can alter amounts, infer a cause or authorize publication. Without a model, the API still provides deterministic guidance.
- sql/pipeline.sql remains an explicit reference implementation for comparison. Historical fixture*.json files and tests/integration.py belong to the earlier DuckDB demo. Use scripts/run_checks.ps1 for the current Spark system.

## Measured results

| Synthetic source rows | Matched IDs | Spark path elapsed | Rows/s | Recompute report | Read draft snapshot |
|---:|---:|---:|---:|---:|---:|
|300,000|99,988|20.90 s|14,354|7.39 ms|1.71 ms|
|3,000,000|999,988|43.18 s|69,482|13.87 ms|1.75 ms|

See benchmarks/results/spark100000.json and benchmarks/results/spark1000000.json. Each wall-clock measurement covers one local[2] run on Linux under Docker Desktop with Python 3.12.9, PySpark 3.5.5 and DuckDB 1.4.3. The interval includes input hashing, Spark startup, Parquet writes, validation, reconciliation, local loading, commit and draft reporting. It excludes fixture generation, container startup, approval and PostgreSQL. Report reads compare equivalent DuckDB queries over seven warm runs after one warm-up. Snapshots trade storage and creation time for faster reads.

The separate Airflow integration dataset contained 299,024 source rows and 100,000 payment IDs. Every label matched. The 97,022 accepted payments comprised 95,013 INR payments totaling 151,249,488.65 and 2,009 USD payments totaling 3,356,173.45. Exceptions comprised 990 invalid IDs, 1,012 amount differences and 976 missing ledger entries. Both this dataset and the deterministic 100,000-ID fixture passed end-to-end publication. The million-ID benchmark stopped at the draft.

See [known issues](docs/BUGS.md) and [test evidence](docs/EVIDENCE.md).
