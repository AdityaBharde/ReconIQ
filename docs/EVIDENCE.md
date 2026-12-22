# Verification record

These checks used synthetic data only. The runner executed against the existing workspace after the first loads. A new checkout requires the Docker images and local dependencies described in README.md.

| Check | Result |
|---|---|
| Docker Spark tests | 12 passed, including CSV, Parquet, all validation rules, decimal totals, real and phantom missing transactions, replay after interruption, approvals, authentication and alerts |
| Independent Spark join | tests/verify_spark.py reproduced all 28 report groups and 99,988 accepted payments directly from raw Parquet |
| PostgreSQL negative test | Changing a staged ledger by 0.01 caused publication to fail. The test found zero committed publication rows for that ID |
| Airflow DAG test | generate → spark_etl → check_labels. Logical date 2025-01-15. First attempt encountered the shared-file lock, then automatic retry succeeded |
| Same-date replay | Two more DAG runs in scripts/run_checks.ps1 returned Already processed and verified all 100,000 labels again |
| Approval and publication | Both Spark batches produced one draft each, review and approval events, matched CSV totals and no duplicate publication on replay |
| FastAPI | TestClient checked date filtering, annual currency aggregation, missing revision, invalid period, exception counts, evidence and three source hashes |
| Local Ollama | smollm2:135m selected the recorded DATE and MISMATCH explanations for IDs 2 and 11. Matched ID 13 and an unknown batch abstained without model calls. A mocked invalid index could not introduce a finding |
| Oracle Free | The isolated SQL*Plus run created check_posting and completed six PL/SQL assertions covering agreement, amount mismatch, missing transaction, missing settlement, missing ledger and both missing counterparts |

## Trace from inputs to output

The dated simulation generated 100,000 transaction rows, 100,000 settlement rows and 99,024 ledger rows. Of the ledger rows, 990 failed the account rule. PostgreSQL received 298,034 valid source facts. Reconciliation produced 97,022 matches, 990 invalid groups, 1,012 amount differences and 976 missing ledger entries. All 100,000 labels agreed. Report totals kept currencies separate.

| Batch | Currency | Approved payments | Amount |
|---|---|---:|---:|
|daily20250115|INR|95,013|151,249,488.65|
|daily20250115|USD|2,009|3,356,173.45|
|spark100000|INR|99,988|50,099,487.22|

The million-payment fixture is a separate ETL benchmark. It was never approved or published. Refer to benchmarks/results/spark100000.json and benchmarks/results/spark1000000.json for measured timings, environment, row counts and query comparisons.

## Reproduction

Run scripts/run_checks.ps1 with -Model after configuring Ollama. The optional -Oracle and -Benchmark paths use the same Oracle harness and benchmark commands tested separately. The generated work directory, dependency wheels, .env and credentials are excluded from source control.
