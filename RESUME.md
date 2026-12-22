# ReconIQ | Financial Reconciliation and Reporting

Python, PySpark, Spark SQL, Apache Airflow, Parquet, PostgreSQL, DuckDB, Docker, FastAPI

- Built a PySpark pipeline that validated and reconciled 3 million synthetic transaction, settlement and ledger rows in 43.18 seconds on a local two-thread benchmark.
- Orchestrated daily batches with Apache Airflow and verified all 100,000 labeled payments, including 2,978 injected exceptions. Tested automatic retry and same-date replay without duplicate reports.
- Implemented maker-checker controls and versioned PostgreSQL reporting with source lineage, independent balance verification, CSV exports and FastAPI endpoints.

## Optional detail for AI-oriented roles

- Integrated a local Ollama model to prioritize rule-backed explanations and tested abstention on missing evidence. Restricted model output to recorded findings, with approval handled separately.

## Interview notes

Three million rows represent one million payment IDs. The timed interval covers CSV hashes through Spark validation, reconciliation, Parquet writes and local draft creation. It excludes generation, image startup, approval, PostgreSQL and API work. PostgreSQL publication was verified separately on two 100,000-ID batches. This is a synthetic, single-host portfolio project. The procedure in Oracle Free was an isolated PL/SQL exercise. No cloud deployment, production scale, regulatory certification or real customer data is implied.
