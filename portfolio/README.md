# ReconIQ public portfolio

Run `python portfolio/run.py` then `python portfolio/render.py` from the repository root with Python 3.11+ and Docker Compose. Open `work/portfolio/site/index.html`. The report is self-contained and contains synthetic rows, truncated IDs and aggregate metrics. Keep the private application, database volumes and credentials separate.

The [workflow](../.github/workflows/portfolio.yml) builds a fresh demo on a GitHub-hosted Ubuntu runner after portfolio changes on main or a manual run. When a host is configured it also runs daily at 03:17 UTC. Set the Actions repository variable PORTFOLIO_DAILY to false to pause scheduling. Check your GitHub runner minutes and spending limit before enabling. Scheduled jobs can start late.

## Publish on Azure Static Web Apps

1. In Azure Portal create a Static Web App using the Free plan and **Other** as the deployment source. Choose the student subscription and a dedicated resource group. No VM, database or API is required.
2. Open **Manage deployment token**. Store its value directly in GitHub under Settings ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ Secrets and variables ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ Actions ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ Secrets as AZURE_STATIC_WEB_APPS_API_TOKEN. Never commit the token.
3. On the Variables tab add PORTFOLIO_HOST with value azure. Open Actions ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ Verified portfolio ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ Run workflow on main. Check the URL on the Azure resource overview after the azure job succeeds.

Alternatively, if GitHub Pages is available, choose GitHub Actions under Settings ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã‚Â ÃƒÂ¢Ã¢â€šÂ¬Ã¢â€žÂ¢ Pages and set PORTFOLIO_HOST to pages. Run the workflow. Use the link in the pages deployment. Do not change the repository visibility to enable hosting.

If no host is configured, download verified-report from the workflow run for a private preview. Each deployment job receives only the HTML artifact. A failed batch leaves the previous deployment untouched. The page flags snapshots older than 36 hours. The seven latest verified summaries use the Actions cache and may reset after eviction.

## Scope

Each batch gets an isolated Compose project and its own PostgreSQL, Kafka and dedicated Delta storage. It stops new payments after at least 600, drains both consumers, checks every source ID against Kafka and compares retained Kafka records with Delta using EXCEPT ALL in both directions. It groups CDC deliveries by source primary key before comparing exact decimal amounts. The report assigns one exception per successful payment. Replay count excludes intentional duplicate settlements. P95 delay measures time from Kafka timestamp to Spark batch start.

The runner removes only the temporary project and volumes after extraction. With [S3 enabled](../infrastructure/aws/README.md), Delta tables and checkpoints persist privately after each run. Otherwise the demo uses temporary local volumes. The workflow runs independent sample batches and leaves Airflow and the private API separate.

## Interactive report

Select an exception bar to filter transactions, then open the transaction ID. The trace uses source creation time, the Debezium envelope timestamp, Kafka partition, offset and record timestamp, and the Spark batch start. Snapshot reads can arrive long after the original payment. All clocks display UTC. The report retains each delivery while the match counts a source record just once. The browser receives abbreviated IDs and integer paise, never raw envelopes or AWS configuration.

The failure lab changes a browser-only copy of a matched payment. Adjust the mismatch amount or move the clock past the simulated 90-second settlement delay. The missing, duplicate and delayed cases are illustrative and do not publish events. Batch history shows an end-to-end average, including orchestration and wait time.
