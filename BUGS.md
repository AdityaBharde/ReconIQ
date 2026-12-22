# Bug and verification log

## Fixed and checked

| Finding | Resolution | Evidence |
|---|---|---|
| Grouping by date, category, account and currency split invalid IDs and produced four phantom missing transactions. | Match by batch and ID, then compare attributes. | test_reconciliation, test_attribute_conflict, test_missing_transaction and both benchmark JSON files |
| DuckDB COPY initially resolved positional arguments in the wrong order and attempted to read the output path. | Number input and destination parameters explicitly. | CSV and Parquet tests |
| Absent or ambiguous files gave a tuple unpacking error. | Require exactly one file per source with a descriptive error. | Code review, no dedicated automated test |
| Installation was initially incomplete when tests started. | Isolated .venv installation completed for core packages. | 10 unit/regression and 3 integration tests passed |
| Scheduled runs would have reused the same random sample across dates. | Seed daily generation with the logical date and use that business date. | test_daily checks the generated date. Airflow execution remains untested. |

## Known limitations and blockers

- The local Docker registry download rejected a certificate while fetching Apache images. No TLS checks were disabled. Spark's separate pip download was still incomplete at the last check. No Airflow or Spark runtime results are claimed.
- Oracle client unavailable. The PL/SQL example has no execution evidence. The optional local LLM has no live model test.
- FastAPI TestClient emitted a Starlette deprecation warning for httpx. Tests still passed on the pinned versions.
- Demo identities are user-supplied. There is no authentication, role management or tamper-proof storage. A database owner can bypass controls. Keep local and use synthetic inputs only.
- The comparison assumes one business date and one row per source and payment. Delayed settlement, partial payments, reversals, fees and double-entry postings need separate business rules.
- Missing IDs cannot reliably link across sources. Multiple null IDs can collapse into one invalid group. Use quarantine row counts to investigate. One primary rule is reported per row.
- Only completed database writes are atomic. The manifest and raw Parquet use a separate checkpoint. Missing input before manifest creation has no database failure event. One writer at a time. No external alert delivery.
- Snapshot publication stores all reconciliation items again per revision. Approval of a new revision does not supersede previous CSVs. Local revision immutability depends on using the application interface.
- The million-ID run is a draft benchmark only. PostgreSQL publication and API verification used the 100,000-ID fixture. The financial rules are illustrative.
