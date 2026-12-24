# Reproducing the Gold benchmark

Run in PowerShell from the repository root after building the Bronze Spark image.

```powershell
docker compose build bronze
$repo = (Get-Location).Path
docker run --rm -v "${repo}:/project:ro" --entrypoint /opt/spark/bin/spark-submit reconiq-bronze:local --master 'local[2]' --driver-memory 1g /project/benchmarks/gold_benchmark.py 100000
docker run --rm -v "${repo}:/project:ro" --entrypoint /opt/spark/bin/spark-submit reconiq-bronze:local --master 'local[2]' --driver-memory 1g /project/benchmarks/gold_benchmark.py 1000000
```

The fixture assigns 98% exact matches, 1% absent bank postings and 1% bank amount differences. The run checks an exact count for each outcome and includes the summed exposure. Each Spark application starts fresh. The reported time covers the Gold decision plan and result aggregation after Spark session initialization. Network ingestion, Silver normalization, S3 requests and writing Delta tables lie outside the measured interval. The legacy files in results/ describe the older Spark/DuckDB path and measure a different scope.

## Measured local results

Both runs used Spark 3.5.5, local[2], 1 GiB driver memory and eight input and shuffle partitions.

| Transactions | Seconds | Transactions per second |
| ---: | ---: | ---: |
| 100,000 | 11.446 | 8,736.7 |
| 1,000,000 | 22.705 | 44,043.0 |

Machine-readable reports are in results/gold100000.json and results/gold1000000.json.

Use the 10000000 option on a machine with sufficient memory and disk. Increase --partitions and compare output distributions and duration. Balanced range inputs help isolate the decision engine. A separate workload with repeat merchant IDs and highly uneven settlement counts is needed to measure production skew. A high throughput run here does not establish sustained end-to-end throughput.

Pass --hourly-usd with the compute rate for all workers used in the run to estimate compute dollars per million. The calculation multiplies the tested duration by that hourly rate and normalizes by count. Add metered object operations, storage, networking and orchestration costs separately for a cloud total. Local measurements leave the price and dollar estimate blank.
