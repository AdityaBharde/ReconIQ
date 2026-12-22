# Dashboard, identity and CI setup

## Synthetic preview

After scripts/run_checks.ps1 has generated both export pairs, run these commands from the repository root in PowerShell.

```powershell
$env:RECON_DASHBOARD_DEMO='1'
.\.venv\Scripts\python -m streamlit run reconiq/web/dashboard.py --server.address=127.0.0.1 --server.port=8511 --server.headless=true
```

The preview has no login and reads only daily20250115-v1 and spark100000-v1 exports under work/spark-demo/work. Keep these synthetic and never enable demo mode on a public service. Remove the environment variable before starting authenticated mode. Dashboard metrics describe the whole batch. Only the chart, amount, table and download use the selected currency.

## Authenticated mode

Register Streamlit with your OpenID Connect provider. Configure a signed roles claim containing a list of ReconIQ role names, the exp claim and an exact callback URL. Use HTTPS in hosted environments. Create .streamlit/secrets.toml locally and keep it outside source control and image builds.

```toml
[auth]
redirect_uri = "https://your-dashboard.example/oauth2callback"
cookie_secret = "replace-with-a-random-secret"
client_id = "replace"
client_secret = "replace"
server_metadata_url = "https://issuer.example/.well-known/openid-configuration"
```

Start Streamlit from the root with RECON_DASHBOARD_DEMO unset. The browser dashboard reads PostgreSQL using read-only transactions. Configure separate least-privilege database credentials before public hosting. The current compose database user owns the local database. Use your provider for MFA, session revocation and account lifecycle.

FastAPI accepts Bearer access tokens from an issuer configured through OIDC_ISSUER, OIDC_AUDIENCE and OIDC_JWKS_URL. Use an API-specific audience, HTTPS issuer and HTTPS key endpoint. The API verifies RS256 signatures, issuer, audience, subject and time claims. Never use the dashboard client ID as the API audience. Send Authorization: Bearer <access-token> to protected endpoints.

| Role | Reports and metrics | Exception records and assistant | API lineage and dashboard approval history |
|---|---|---|---|
| viewer | yes | no | no |
| analyst | yes | yes | no |
| auditor | yes | yes | yes |

CLI maker and checker identities remain separate from the web roles. A web role cannot approve a payment report. Live provider sign-in, browser session policies and production hardening require deployment testing.

## Checks and delivery

Run python -m unittest tests.web_checks -v after the demo publications. The tests use real PostgreSQL, a simulated Streamlit identity and generated test signing keys. The Docker Spark regression test test_incremental_batches appends a distinct batch, checks the prior totals, and replays the new manifest. This verifies batch increments only. There is no row-level CDC or upsert across batches.

.github/workflows/verify.yml runs Docker Spark tests, an independent corruption check, two DAG runs, approval and publication simulations and dashboard and access tests. Version tags produce a source ZIP after successful checks. No deployment or publishing credentials are included. Verify on a GitHub-hosted runner before claiming hosted CI. GCP requires an authorized target project, region, identity configuration, managed persistence and deployment credentials.

## Scheduler and alerts

After building, start docker compose --profile etl up -d pipeline. Inspect docker compose ps and docker compose logs pipeline. The scheduler health check probes its local Airflow job every minute. Stop the service before running other writers. Monitoring exists only while the service is running. Configure a separate external monitor for complete host outages.

Optionally set RECON_FAILURE_WEBHOOK in the ignored .env and recreate the scheduler. An Airflow task failure after retries sends an HTTPS JSON POST with service, severity, batch and task only. Local alerts remain available if transport fails. Use a trusted endpoint. No real receiver has been contacted.
