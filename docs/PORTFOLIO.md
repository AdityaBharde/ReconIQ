# ReconIQ portfolio and verification guide

ReconIQ follows a synthetic payment from the gateway, bank and ledger through change capture, data quality checks and reconciliation. The public portfolio publishes verified batches through Azure Static Web Apps. [Public portfolio](https://reconiq.adityabharde.dev/)

## Reproduce the project

Start the local source and streaming services from the repository root.

```powershell
docker compose up -d --build
```

Build an isolated report from a fresh simulation. This command uses Docker and Python, then creates the browser-ready report at `work/portfolio/site/index.html`.

```powershell
$env:PORTFOLIO_GOLD = 'true'; python portfolio/run.py; if ($LASTEXITCODE -eq 0) { python portfolio/render.py }
```

Running **Verified portfolio** from the repository Actions page exercises the hosted demo path with the repository's configured storage and hosting. See the lakehouse guide to configure Gold publishing and access to private prefixes. [Lakehouse operations](LAKEHOUSE.md) Â· [Verified portfolio workflow](../.github/workflows/portfolio.yml)

## Trace the data

```mermaid
flowchart LR
    P[Payment gateway PostgreSQL] --> D[Debezium CDC]
    B[Bank PostgreSQL] --> D
    L[Ledger PostgreSQL] --> D
    D --> K[Kafka topics]
    K --> R[Bronze Delta]
    R --> S[Silver state]
    S --> Q[Quarantine and data quality]
    S --> G[Gold reconciliation]
    G --> H[Decision history]
    G --> A[Verified portfolio]
    S --> T[Glue and Athena]
    G --> T
    T --> W[dbt Iceberg warehouse]
```

| Layer | Identity and contents |
| --- | --- |
| Bronze | Kafka topic, partition and offset identify a delivery within a dataset. Original key, value and headers accompany the Kafka and ingestion timestamps. |
| Silver | Source table and source record ID identify current state. The CDC event ID and source position preserve ordering and lineage. Rejections include a reason and retain the original payload. Amounts use exact decimals and event timestamps use UTC. |
| Gold | Transaction ID groups payment, bank postings and ledger postings. Decision change detection records the outcome, exposures, rule, reason and lineage fingerprint. The history keeps each decision ID and sequence. |
| Warehouse | Source and decision surrogate keys identify the facts. Shared dimensions describe calendar dates, payment methods, currencies and observed merchant versions. |

The Bronze-to-Gold processing path uses Delta's transaction log for incremental Silver input and idempotent merges. Gold aggregates valid postings per exact transaction identifier, including multiple partial postings. It compares both statement sides against expected amounts. Unresolved payments can change state when new postings arrive or an SLA expires. The Gold history captures changed decisions before the current projections are rebuilt. [Silver code](../silver/main.py) Â· [Gold rules](../gold/main.py) Â· [Warehouse contract](../warehouse/README.md)

## Measured results

### 1. End-to-End Local Demo & Timed Kafka-to-Gold Benchmark

- **Latest Verified Local Demo (`lakehouse/run_demo.py`, `PRS-01`)**: Verified `[656, 637, 638]` source rows (`1,931` events) with exact Kafka-to-Bronze Delta parity (`{"kafka": 1931, "delta": 1931, "missing": 0, "extra": 0}`), exporting `656` Gold decisions to `work/portfolio/latest.json` and `work/portfolio/site/index.html` (`645,650` bytes).
- **Timed End-to-End Kafka-to-Gold Benchmark (`PRF-01`, `PIPE-RC`, `-p reconiq-pipe-rc`)**: Processed `2,373` source rows (`854 + 745 + 774`) == `2,373` Kafka == `2,373` Bronze (`missing: 0, extra: 0`), `2,359` Silver accepted + `14` rejected (`854` distinct active transactions), and `854` Gold decisions (`675` matched, `109` pending, `46` exceptions, `24` excluded, `INR` exposure `210077.86`) in **`80.728 s`** wall time (Bronze `30.085 s` [`12.625 s` Spark batch] + Silver `25.980 s` + Gold `24.663 s`; `63.268 s` Spark-only).

### 2. Gold-Only Decision Benchmarks (`benchmarks/gold_benchmark.py`)

Measured stages: in-memory Spark `range()` -> `gold.main.decide` -> `.groupBy("rule").agg(...)` (excludes Spark startup, Kafka/Bronze/Silver, Delta writes, and S3).

| Transactions | Input Rows | Wall Time | Throughput | Exposure (INR) | Evidence |
| ---: | ---: | ---: | ---: | ---: | --- |
| 100,000 | 299,000 | 11.446 s | 8,736.7 tx/s | 101000.00 | [100K Gold result](../benchmarks/results/gold100000.json) |
| 1,000,000 | 2,990,000 | 22.705 s | 44,043.0 tx/s | 1010000.00 | [1M Gold result](../benchmarks/results/gold1000000.json) |
| 10,000,000 | 29,900,000 | 86.692 s | 115,350.3 tx/s | 10100000.00 | [10M Gold retry log](../work/rc-pipeline/gold-benchmark-10m-retry.log) (`--driver-memory 2g`, `ExitCode=0`, `OOMKilled=false`) |

### 3. Prior Local Spark Draft Fixtures & Warehouse Publication

The values below come from committed local Spark fixture results and cover the timed path through draft creation. The run included hashing, validation, matching, Parquet writes and local loading. The timed interval ends at draft creation, before PostgreSQL publication. Runtime was Spark 3.5.5 with two local threads, Python 3.12.9 and DuckDB 1.4.3 in Docker on WSL2. [Benchmark methodology](../README.md)

| Payment IDs | Source rows | Wall time | Source rows/s | Matched |
| ---: | ---: | ---: | ---: | ---: |
| 100,000 | 300,000 | 20.90 s | 14,354 | 99,988 |
| 1,000,000 | 3,000,000 | 43.18 s | 69,482 | 999,988 |

[100,000-ID result](../benchmarks/results/spark100000.json) · [1,000,000-ID result](../benchmarks/results/spark1000000.json)

A separate Airflow and PostgreSQL publication test reproduced every expected label for 100,000 synthetic payment IDs. It produced 97,022 matches and 2,978 exceptions. The same logical date replayed without duplicate reports. The documented results distinguish this warehouse publication path, the local Spark draft benchmark and the cloud Bronze recovery test. [Publication evidence](EVIDENCE.md)

## Roadmap verification status

All 14 implementation steps (`ING-01` through `PRS-01`) are **`locally verified`** in [`work/agent-ledger.md`](../work/agent-ledger.md):

| Scope | Verified Local Evidence | Pending Cloud Scope |
| --- | --- | --- |
| Ingestion & CDC (`ING-01`) | `check_connectors.py` (`0` unhealthy), `validate_events.py`, `test_cdc.py` (`20,001` unique changes), `cdc_recovery.ps1` | — |
| Bronze / Silver / Gold (`BRZ-01`, `SLV-01`, `GLD-01`) | `bronze_recovery.ps1` (`100,000/100,000` Kafka/Delta), `silver_delta.py`, `gold_checks.py`, `run_demo.py` (`1,931` events, `656` Gold decisions) | S3/cloud runs pending AWS approval |
| Warehouse & dbt (`WH-01`) | `catalog_sql.py` (`CREATE DATABASE` + `9` external Delta DDLs), `dbt parse` exit `0` (`dbt-core==1.11.17`, `dbt-athena==1.11.3`) | Live Glue + Athena `dbt build` pending AWS approval |
| Orchestration & Infra (`ORC-01`, `INF-01`, `CICD-01`) | Airflow `3` DAGs + `lakehouse_writer` pool, Terraform `validate` & `test` (`4` passed in `infrastructure/aws`, `2` passed in `infrastructure/cloud/registry`), `verify_rollback` | `terraform apply`, live `ecr-release.yml`, cloud deployment pending AWS approval |
| Observability & Analytics (`OBS-01`, `ANL-01`) | Prometheus (`3` alert rules), Grafana (`12.1.1`), OpenLineage emission, `live_monitor`, headless Edge `verify_dashboard.cjs` (`656` decisions, `0` errors) | Cloud webhook/alerting & S3 hosting pending AWS approval |
| Benchmarks & Release (`PRF-01`, `PRS-01`) | `100K` (`11.446 s`), `1M` (`22.705 s`), `10M` (`86.692 s`) Gold-only; `2,373`-event (`80.728 s`) Kafka-to-Gold; Wave 6 `19` unit tests + demo + rollback | S3 benchmarks pending AWS approval |

## Recover and verify

| Scenario | How to verify |
| --- | --- |
| Kafka broker interruption | Run `tests/cdc_recovery.ps1` against the local Compose stack. Check the source-to-Kafka comparison when the broker returns. |
| Spark crash | Run `tests/bronze_recovery.ps1` from PowerShell and review delivery equality after the restart. |
| S3 checkpoint on a fresh runner | Run **Seed S3 recovery test**, then inspect **Verify S3 recovery**. The expected audit shows 100,000 Kafka records, 100,000 Delta records, zero missing and zero extra. |
| Historical source replay | Use a separate dataset and checkpoint. Source offsets refer to the original Kafka generation. Keep the Delta table and its matching checkpoint together. |

For a suspected loss, compare retained Kafka deliveries against Bronze by topic, partition and offset, including the payload bytes. Inspect Silver's accepted and rejected audit entries next. For payment-level discrepancies, read Gold decision history and trace the decisions back to the Silver record IDs. Report throughput and cost against the exact measured path and dataset. [S3 recovery instructions](../infrastructure/aws/README.md) Â· [Lakehouse recovery notes](LAKEHOUSE.md)

## Walkthrough & visual evidence

Verified PNG screenshots and the step-by-step release walkthrough are documented in [`work/rc-synthesizer/RELEASE_WALKTHROUGH.md`](../work/rc-synthesizer/RELEASE_WALKTHROUGH.md) (no recorded video file exists).

| View / Evidence | Screenshot Artifact |
| --- | --- |
| Gold Dashboard Overview (`#overview`) | `work/rc-synthesizer/screenshots/dashboard-overview.png` |
| Gold Analytics (`#goldNav`) | `work/rc-synthesizer/screenshots/dashboard-gold-analytics.png` |
| Transaction Trace (`#trace`) | `work/rc-synthesizer/screenshots/dashboard-trace.png` |
| Failure Lab (`#lab`) | `work/rc-synthesizer/screenshots/dashboard-failure-lab.png` |
| Prometheus Targets (`http://127.0.0.1:9090/targets`) | `work/rc-synthesizer/screenshots/prometheus-targets.png` |
| Grafana Dashboard (`http://127.0.0.1:3000/d/reconiq-pipeline/reconiq-pipeline`) | `work/rc-synthesizer/screenshots/grafana-dashboard.png` |

## Resume bullets

- Built ReconIQ, a synthetic financial reconciliation pipeline using PostgreSQL, Debezium, Kafka, Spark and Delta Lake, with scheduled report publishing and transaction-level lineage.
- Benchmarked 10M synthetic transactions (29.9M input rows) in 86.692 s (`115,350.3 tx/s`) in Gold-only Spark reconciliation and timed an end-to-end 2,373-event Kafka-to-Gold run in 80.728 s (`0` missing/extra records).
- Verified 100,000 labeled payment IDs through Airflow batch orchestration and PostgreSQL publication, including 2,978 exceptions and idempotent same-date replay.
