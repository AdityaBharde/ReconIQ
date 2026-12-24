# ReconIQ Athena warehouse

The existing PostgreSQL warehouse serves the approved reports. This dbt project serves analytical queries over curated Silver and Gold Delta Lake data. Athena engine 3 reads native Delta Lake tables through AWS Glue. The dbt adapter writes facts as Iceberg tables in a separate analytics location. [Athena Delta Lake setup](https://docs.aws.amazon.com/athena/latest/ug/delta-lake-tables-getting-started.html) and [dbt Athena setup](https://docs.getdbt.com/docs/local/connect-data-platform/athena-setup).

## Register the sources

Run this command after the Silver and Gold writers have initialized the tables. Copy the generated statements into the Athena editor and execute each statement in an engine 3 workgroup. The database and external table definitions persist in Glue. Set --dataset to the Bronze dataset name used by the lakehouse batch. Use --prefix for a shared parent path above silver and gold.

```bash
python warehouse/catalog_sql.py --bucket YOUR_PRIVATE_LAKE_BUCKET --database reconiq_lake --dataset events
```

Set RECONIQ_GLUE_DATABASE to the database you registered if it differs from reconiq_lake. Use a dedicated private bucket or approved prefix for analytics output. The dbt caller requires read access to the registered Delta paths, read/write access to its analytics results and Iceberg paths, and narrowly scoped Athena and Glue access. Configure AWS authentication through the usual SDK credential chain or your approved execution role. Athena scans and S3 requests can incur charges. Obtain provisioning approval before setting up any billable cloud resources.

## Build and test

Set RECONIQ_ANALYTICS_BUCKET to the analytics bucket name. Set AWS_REGION and RECONIQ_ATHENA_WORKGROUP to the region and workgroup you are using. Run from the project root with Python 3.11 or 3.12.

```bash
python -m pip install -r warehouse/requirements.txt
dbt parse --project-dir warehouse --profiles-dir warehouse
dbt build --project-dir warehouse --profiles-dir warehouse
```

The default dev target uses reconiq_analytics_dev and the dev output prefixes. Set RECONIQ_DBT_TARGET to prod for reconiq_analytics and the prod prefixes. Apply the workgroup's per-query scan limit and keep the result prefix private. dbt sources, refs and docs describe the dependency graph. Build the docs catalog with `dbt docs generate --project-dir warehouse --profiles-dir warehouse`.

| Model | Grain |
| --- | --- |
| fact_transactions | Latest gateway row per payment ID, including tombstones |
| fact_settlements | Latest bank row per settlement ID, including tombstones |
| fact_reconciliation | Immutable decision per decision ID |
| fact_exceptions | Outstanding decision per Gold exception |
| dim_merchant | Merchant name per observed version |
| dim_date | Calendar day |
| dim_payment_method | Observed payment method |
| dim_currency | Observed currency |

Facts preserve source and decision keys. Transaction and settlement ingestion compares the CDC event ID for each source key. Reconciliation ingestion merges decision IDs. These comparisons handle corrections with older business timestamps and replays. Reads scan current Silver data on each build. Merge inputs contain only new or changed records. Dates carry integer relationship keys, UTC timestamps are represented in epoch milliseconds, and daily Iceberg partitions support date filters on each fact. For an active payment or settlement count, filter on `not is_deleted`.

The merchant snapshot tracks versions observed by scheduled dbt runs. A changed fact links to the merchant version visible when dbt processes it. Changes between snapshot runs cannot be reconstructed by this snapshot alone. When rebuilding the warehouse, preserve the merchant snapshot so historic version keys remain available. Do not repoint an existing Glue source to a different dataset generation.

```sql
select payment_date, currency_key, count(*) as payments, sum(amount) as amount
from reconiq_analytics.fact_transactions
where payment_date between date '2026-01-01' and date '2026-01-07'
  and not is_deleted
group by payment_date, currency_key
order by payment_date, currency_key;
```
