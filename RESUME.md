# ReconIQ | Financial Reconciliation and Reporting

Python, SQL, DuckDB, Parquet, PostgreSQL, Docker Compose, FastAPI

- Built a three-way reconciliation pipeline that processed 3 million synthetic transaction, settlement and ledger rows in 14.5 seconds on a local DuckDB benchmark.
- Verified all 100,000 labels in a separate payment simulation, including 2,990 injected discrepancies across validation failures, missing ledger entries and amount mismatches.
- Implemented versioned reports, maker-checker workflow checks and PostgreSQL publication with independent aggregate verification. Covered recovery, duplicate prevention, approval gates and API behavior with 13 automated tests.

## Interview notes

The largest benchmark represented one million payment IDs, each usually represented by three rows. Its timer excludes data generation and PostgreSQL publication. The 100,000-ID fixture was separately published using simulated identities. The second generator uses synthetic distributions. No real customer data or regulatory certification. Spark, Airflow, Oracle and live LLM execution remain outside verified claims.
