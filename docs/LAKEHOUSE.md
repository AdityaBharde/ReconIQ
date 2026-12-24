# ReconIQ lakehouse

```mermaid
flowchart LR
  A[Three PostgreSQL sources] --> B[Debezium]
  B --> C[Kafka topics]
  C --> D[Bronze Delta]
  D --> E[Silver CDC state]
  E --> F[Gold decisions and history]
  E --> Q[Quarantine and quality metrics]
  F --> G[Glue Catalog and Athena]
  G --> H[dbt dimensions and facts]
  F --> I[Verified Azure portfolio]
```

## Run locally

Start the source stack with `docker compose up -d`. Run the bounded Bronze-to-Gold demo from the repository root in PowerShell.

```powershell
python lakehouse/run_demo.py
```

Open `work/portfolio/site/index.html`. The demo uses a separate Compose project, verifies every source ID against Kafka, compares Kafka with Bronze, then produces Silver and Gold before building the static report. Its temporary Delta volumes are removed after export. For the retained local Bronze stream use the following command while Bronze is running.

```powershell
docker compose -f compose.yaml -f compose.lakehouse.yaml run --rm --no-deps bronze all
```

Use a separate checkpoint per Bronze dataset and never reuse a checkpoint when Kafka is recreated. Silver validates nested Debezium envelopes, standardizes decimals and UTC times, quarantines rejected records, and keeps soft-deleted source state. Spark micro-batch commits resume through its checkpoint. Use Silver's audit table to compare input and accepted or rejected deliveries. The Gold history table records rule, reason, lineage fingerprint and decision sequence. Scheduled runs reevaluate pending payments against the SLA. Gold projections can be rebuilt from committed history after partial failure.

## Scheduling and metrics

Build the Bronze image first using `docker compose build bronze`. Start the local lake scheduler with `docker compose -f compose.yaml -f compose.airflow-lake.yaml up -d lake-airflow`. It uses SQLite and a single Airflow writer pool. Keep other Silver and Gold writers stopped while it runs. For replay from an earlier source snapshot use a separate dataset and checkpoint. A historical cutoff earlier than existing Gold history is rejected.

Start the monitoring services with `docker compose -f compose.yaml -f compose.observability.yaml --profile observability up -d --build`. Prometheus is on localhost:9090 and Grafana on localhost:3000. Use the provisioned Prometheus datasource. The rules surface in the Prometheus Alerts view. Set LAKE_MONITOR_STREAM=true when using the observability overlay to schedule a five-minute streaming freshness check. Set LAKE_ALERT_WEBHOOK for Airflow failure notifications.

## Publishing with Gold

Set the portfolio workflow variable PORTFOLIO_GOLD to true only after enabling Silver, Gold and quarantine access for the GitHub role. Scope the added IAM permissions to these prefixes and retain the existing Bronze and checkpoint permissions. Keep the bucket private. Review the Athena warehouse instructions for storage and catalog configuration. Apply cloud changes only after approving billable resources.

## Performance evidence

The committed 100,000 and 1,000,000 results under benchmarks/results are prior Spark fixture measurements. They do not measure the current Kafka-to-Gold path. The 100,000-record S3 recovery workflow verifies input and output equality for Bronze. Benchmark the current full path separately before quoting throughput or cloud cost.


Set OPENLINEAGE_URL to a running [Marquez](https://marquezproject.ai/docs/quickstart/) collector URL to receive OpenLineage START, COMPLETE and FAIL events. Dataset events only include storage paths and job metadata. The default logs them as JSON.

Set LAKE_DBT_ENABLED=true when building the lake scheduler only in an environment with approved AWS credentials, a registered Glue catalog, a configured Athena workgroup and a separate analytics output bucket. The dependency runs dbt models and tests after Gold. See [warehouse setup](../warehouse/README.md).
