# ReconIQ

Local synthetic payment reconciliation and reporting demo. No customer data, official submissions or live payment connections.

## Results

Windows 11, Python 3.12.10, DuckDB 1.4.3. Each batch used three generated CSVs. One wall-clock run per size includes hashing, Parquet landing, SQL validation, reconciliation, draft creation, commit and status queries. It excludes generation, opening the database and publishing to PostgreSQL.

| Source rows | Matched IDs | Seconds | Rows/s | Recompute | Read snapshot |
|---:|---:|---:|---:|---:|---:|
|300,000|99,988|2.06|145,654|8.84 ms|1.67 ms|
|3,000,000|999,988|14.50|206,962|20.42 ms|2.09 ms|

Report reads are medians of seven warm runs after one warm-up. benchmark.py checks equality with direct SQL aggregation. Snapshot creation costs time and space. Measurements are specific to this machine. See fixture100000.json and fixture1000000.json. Internal seconds exclude final commit and status, so use wall_seconds for comparisons. Both benchmarks used the deterministic fixture. The second, varied simulator had 97,010 matched, 984 invalid, 977 mismatched and 1,029 missing ledger entries. All 100,000 labels agreed.

## Architecture

```mermaid
flowchart LR
  CSV[Three CSV or Parquet sources] --> Raw[Parquet per batch]
  Raw --> Stage[DuckDB standardized rows]
  Stage --> Q[Quarantine]
  Stage --> R[Reconciliation by batch and ID]
  R --> T[Matched totals by day, category and currency]
  T --> A[Draft then review then approval]
  A --> Export[CSV]
  A --> PG[PostgreSQL snapshots]
  PG --> API[FastAPI reports and lineage]
  Q --> API
```

## Reproduce from a clean checkout in PowerShell

Use Python 3.12 and Docker Compose. On the existing workstation the environment, .env and populated demo already exist. Skip initialization and benchmarks there. Never overwrite the local .env of a populated PostgreSQL volume.

```powershell
python -m venv .venv
$env:Path="$PWD\.venv\Scripts;$env:Path"
python -m pip install -r requirements.txt
if (!(Test-Path .env)) { "WAREHOUSE_PASSWORD=$([guid]::NewGuid().ToString('N'))" | Set-Content -Encoding ascii .env }
docker compose up -d --wait warehouse
python -m unittest -v
python benchmark.py 100000
python benchmark.py 1000000
python recon.py explain fixture100000 11
python recon.py review fixture100000 1 demo-checker
python recon.py approve fixture100000 1 demo-checker
python recon.py export fixture100000 1
python warehouse.py fixture100000 1
python integration.py -v
python simulate.py work/sim 100000
python recon.py run simulation work/sim demo-maker
python check_labels.py simulation work/sim
```

Benchmarks intentionally refuse to time an already-completed batch. For additional data use a fresh batch name and a folder with transactions, settlements and ledger, each ending in .csv or .parquet. Each requires id, account, day, category, currency and amount. Use ISO dates and positive decimal amounts. Ingestion is incremental by independent batch, with no cross-batch deduplication.

## Explore the populated demo

```powershell
$env:Path="$PWD\.venv\Scripts;$env:Path"
docker compose up -d --wait warehouse
python recon.py status fixture100000
python recon.py explain fixture100000 11
python -m uvicorn api:app --host 127.0.0.1 --port 8000
```

Open http://127.0.0.1:8000/docs. Stop the server before writing to DuckDB. Stop PostgreSQL with docker compose stop warehouse when done.

- /reports/fixture100000/1?day=2026-01-14&currency=INR returns 3,571 CARD payments totaling INR 1,788,821.03. ID 13 contributes INR 1.13. Check /reports/fixture100000/1/lineage/13 for source hashes, v1 rules and all three amounts.
- /assistant/fixture100000/11 returns recorded evidence. The ledger is INR 1.12 versus INR 1.11 on both other sources. No cause is inferred. ID 13 has no exception, so the assistant abstains.
- /batches/simulation shows counts, rejections, duration and audit events. The batch status changes to FAILED on caught processing errors. The CLI exits with an error. No external notifications are configured.

## Data contract and recovery

schema.sql defines batch state, file hashes, date and account dimensions, report revisions, totals and audit steps. pipeline.sql creates standardized, quarantine, facts and reconciliation. Each valid fact represents one source row. One reconciliation row represents a batch and ID. IDs should be nonempty and unique per source. The first validation failure wins. REQUIRED, DATE, FORMAT, CURRENCY, LIMIT, ACCOUNT and DUPLICATE are defined in recon.RULES. Only INR and USD and accounts A0 through A99 are accepted. Amounts use DECIMAL(18,2). Invalid groups take precedence over missing records, attribute differences and amount mismatches. Only OK contributes to the draft.

The manifest commits before processing. An exception rolls back database writes, records failure and allows a retry with identical inputs. Raw files can survive rollback and are regenerated. A completed batch is skipped. Changed files require a new ID. test_retry simulates an exception after draft creation and verifies one report and 16 groups after recovery.

Use python recon.py revise BATCH MAKER to create a new draft from the same reconciled facts. A checker distinct from the maker performs review and approval in order. The CLI enforces workflow, without authentication. Each CSV contains the revision and rules version. warehouse.py copies approved revisions and evidence in a transaction and compares every grouped balance and count before committing. PostgreSQL triggers block ordinary update, delete and truncate operations on snapshot tables.

## Optional components and verification limits

- verify_spark.py is an independent local Spark SQL parity check on raw Parquet. Install pyspark==3.5.5 with JDK 17 and run python verify_spark.py fixture100000. This path is unverified and excluded from benchmarks.
- Dockerfile.airflow packages a daily Airflow DAG. Build with docker build -f Dockerfile.airflow -t reconiq-airflow . then run docker run --rm -v reconiq_airflow_work:/opt/reconiq/work reconiq-airflow bash -c "airflow db migrate && airflow dags test reconiq 2025-01-01". The DAG generates a dated fixture, runs the batch and checks labels. No automatic approvals. The image and DAG runtime remain unverified.
- Oracle Free users can run @oracle.sql in an empty practice schema for an isolated procedure and six assertions. Oracle was unavailable locally. The PostgreSQL protection function uses PL/pgSQL, a different language.
- Optional OLLAMA_MODEL enables localhost-only prioritization among retrieved rule messages. The API only accepts an index into supplied evidence. The default is deterministic. Live model integration is unverified.

See BUGS.md for limitations and RESUME.md for supported claims.
