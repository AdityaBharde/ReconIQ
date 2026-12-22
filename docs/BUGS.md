# ReconIQ defect and verification log

## Resolved or mitigated

| Finding | Action and evidence |
|---|---|
| Invalid dates or accounts split a payment into two groups, causing four phantom missing transactions. | Group by batch and ID first and compare attributes afterward. The Spark fixture contains exactly nine invalid IDs and three other exceptions. Regression tests include an actual missing transaction. |
| Null IDs collapsed into a single group. | Spark assigns a temporary grouping value per missing-ID row. These remain quarantined and cannot establish a business match. |
| DuckDB COPY confused input and output parameters. | Explicit numeric bind parameters in the reference engine. CSV and Parquet cases passed. |
| Missing or ambiguous input files produced an unpacking error. | Require one file per source. test_alert checks a missing folder and its JSON failure event. |
| A completed batch could be incorrectly presented as processed by a new engine. | Record engine metadata, treat historical snapshots as reference runs and reject engine changes for the same ID. |
| API encountered a syntax error while adding evidence metadata, then failed on the old schema. | Corrected indentation and applied sql/schema.sql through recon.connect before read-only access. The original API suite passed after migration. |
| Reusing the same generator seed would repeat business dates. | Daily task uses the logical date as seed and business day. test_daily and Airflow replay passed. |
| First Spark benchmark failed after draft commit because the version attribute was misspelled. | Corrected __version__ and reran both benchmarks in an empty container directory. Previously committed drafts are never timed as fresh runs. |
| PostgreSQL three-way verification ran for over a minute on newly copied facts. | Canceled the test query, refreshed planner statistics after COPY and imposed a 60-second limit on the join. Both batches subsequently published. A corruption test verified transactional rollback. |
| Host publication held the DuckDB writer lock while the DAG started. | Observed one failed attempt followed by a successful Airflow retry. The runner sequences writers. Concurrent writers remain unsupported. |
| Ollama preferred the group-level INVALID explanation to the underlying date error. | Remove the generic candidate when a specific failure exists. Live tests returned DATE and MISMATCH, skipped missing evidence, and ignored an injected out-of-range selection. |
| Docker downloads initially failed certificate verification. Core dependency installation also raced the first test. | Standard TLS retries succeeded. The image uses a locally staged Linux wheel. Test runner installs dependencies before tests. No certificates were disabled. |

## Current limitations

- Use one writer per workspace. Stop the local API before reprocessing, approvals or publication. Rerunning with a different manifest needs a new ID. There is no cross-batch deduplication.
- CLI roles guard ordinary interactive actions. Internal Python functions, scheduled service jobs and synthetic tests run inside a trusted environment. A user with direct file or database administration privileges can bypass application controls. Published tables reject ordinary updates, deletes and truncation. This is not a tamper-proof vault.
- The PostgreSQL fact migration populates new revisions. Legacy publications created before the migration retain their existing items and summary without backfilled source facts.
- Rules assume one row per source per ID, same reporting day, no delays, partial settlement, reversals, fee netting or double-entry posting sets. Each rejected row receives its first failing rule. Account master data is synthetic.
- A failed transaction may leave intermediate Parquet files. Retries replace them. Before registration, errors go to the local alert file. No email or external alert delivery is configured.
- Spark emitted warnings about missing ps and native Hadoop libraries in the Airflow image. Java fallback completed all tests. Starlette warns about future httpx TestClient changes. The pinned test stack worked.
- The live model test covers two failures and abstention, not general financial reasoning. No model can write reports or approve revisions through the API.
- All timing is local and single-run. Data generation, PostgreSQL publication and API calls are outside the Spark benchmark. The scheduler was exercised with Airflow DAG test runs, not monitored continuously.
