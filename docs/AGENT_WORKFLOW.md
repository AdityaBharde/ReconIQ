# ReconIQ eight-agent execution guide

Use this guide to finish and maintain ReconIQ across Steps 1–14. Start from the current checkout and verify existing work before replacing it. [Lakehouse setup](LAKEHOUSE.md) · [Portfolio evidence](PORTFOLIO.md) · [Cloud deployment](../infrastructure/cloud/README.md)

## Roles and model assignment

| Role | Model | Owns |
|---|---|---|
| 1. Orchestrator | `gpt-6.3-astra` · high | Scope, dependencies, shared contracts, release decisions and acceptance. |
| 2. Data pipeline worker | `gpt-6.2-sol` · medium | Simulators, PostgreSQL, Debezium, Kafka, Bronze, Silver, Gold, reconciliation and pipeline benchmarks. |
| 3. Platform worker | `gpt-6.2-sol` · medium | Docker, Airflow, AWS, Glue, Athena, Terraform, observability, CI/CD and rollback. |
| 4. Analytics worker | `gpt-6.2-sol` · medium | dbt models, anomaly detection, Gold-backed dashboard, transaction tracing and failure simulations. |
| 5. Planner and router | `gpt-6-luna` · medium | Inventory, dependencies, scoped tickets and explicit acceptance criteria. |
| 6. Memory and context manager | `gpt-6-luna` · low | Task ledger, changed files, contract decisions, exact commands and evidence links. |
| 7. Reviewer and verifier | `gpt-6.2-sol` · high | Independent review and reruns. Escalate disputed money, CDC, IAM or recovery behavior to the orchestrator. |
| 8. Synthesizer | `gpt-6-luna` · medium | README, diagrams, walkthrough, screenshots, résumé bullets and final status from verified evidence. |

Eight roles describe the whole assignment. With four total slots, reserve one for the orchestrator and run up to three subagents at a time. Workers send findings and requests through the orchestrator. The orchestrator passes dependencies to the next worker.

## Run the project in waves

1. **Inventory and plan.** Run `git status --short` and `git log -5 --oneline`. Read the roadmap, Compose files, workflow definitions, `docs/LAKEHOUSE.md`, `docs/PORTFOLIO.md`, and prior test output. Record the base commit and existing edits. Give the planner and memory agent the initial inventory. Mark every roadmap item as pending, implemented, locally verified, or cloud verified.
2. **Verify Steps 1–3.** Confirm the three sources and Kafka connectivity. Audit Kafka-to-Bronze completeness. When using a saved broker for recovery, verify the resumed checkpoint and compare counts, missing rows, and extra rows. Link prior cloud evidence only when it identifies the run and dataset.
3. **Finish Steps 4–5.** The pipeline worker owns Silver and Gold. Use an isolated dataset and run `python lakehouse/run_demo.py` from the repository root. The demo builds its own Compose stack. Verify quarantine reasons, late updates, tombstones, retry behavior, replay idempotency, settlement SLA boundaries, partial settlements, refunds, and exposure. Freeze the Silver and Gold table contracts before dependent implementation.
4. **Build Steps 6–12 in parallel.** The platform worker can prepare orchestration, infrastructure and monitoring while the analytics worker builds warehouse, anomaly and dashboard features against the agreed contracts. The data worker can run isolated correctness and recovery checks. Validate Glue registration and `dbt build` with approved AWS access. Check each dashboard metric against Gold, trace decisions to source records and label browser simulations. Verify retries, concurrency, alerts, lineage, CI, deployment and rollback against the appropriate environment.
5. **Measure Step 13.** Run the approved 100K and 1M benchmarks, then attempt 10M within the resource limit. Record dataset size, hardware, Spark config, elapsed time, throughput, recovery time and the measured stages. Compare source and target data before reporting zero loss. Report compute estimates separately from measured cloud costs.
6. **Present Step 14.** The verifier independently reruns the release checks. The synthesizer uses the ledger to update architecture and contracts, publish benchmark results, capture verified screens, create the walkthrough, and draft résumé bullets. The orchestrator reports what is tested locally, deployed, verified in cloud, or blocked.

The order inside each wave follows the data dependencies. Workers can prepare code and tests before a dependency lands if the contract is settled. Actual acceptance uses the integrated output.

## Assign one bounded task at a time

Copy this into each worker assignment.

```text
Goal
  One observable result from a named roadmap step.

Ownership
  The files or directories this worker may edit.
  Dependency contracts and any existing changes to preserve.

Inputs
  The commands, environment, datasets and test evidence already available.

Acceptance
  Exact test command, expected result and the evidence to retain.
  Any test that requires cloud access or a billable resource.

Return
  Changed files, commands and exit statuses, relevant counts,
  limitations, and the next dependency or blocker.
```

Keep overlapping changes, public deployment, and shared environment updates with the orchestrator. Start read-only inspection and local tests while shared dependencies are being reviewed.

## Guardrails

- **Git and workspace.** Preserve pre-existing edits and untracked user files. Assign one owner per contested file. Review the diff and stage explicit paths before any authorized commit. Push and publish only within the user's authorization.
- **Data and financial decisions.** Use synthetic inputs for public artifacts. Store money in exact decimal or minor units, group totals by currency, and preserve source IDs and Kafka coordinates in private lineage. Distinguish repeated deliveries from separate settlement records. Anomaly scores suggest review priorities. Financial adjustments require authorized approval.
- **Checkpoints and writes.** Use one writer per Delta dataset. Preserve the Kafka broker and its offset namespace when testing restart recovery. Use separate dataset paths and checkpoints for fresh brokers or historical replay. Scope teardown to the isolated test project. Respect retention checks during maintenance.
- **Credentials and cloud charges.** Keep tokens, account credentials, Terraform state, and raw customer data out of commits, artifacts and logs. Use GitHub OIDC and scoped AWS roles. Get explicit approval before provisioning billable cloud resources. Record the plan, expected cost and rollback or teardown procedure. Budget alerts provide notifications.
- **Evidence.** An implementation and a parsed config have different acceptance criteria from a live run. A passing fixture benchmark applies only to the stages it measured. A screenshot proves the rendered view, and reconciliation claims require checked data and an audit. Mark skipped checks and their blockers explicitly.
- **Failure handling.** Retry transient failures within the task's time and cost limits. For correctness failures, capture the smallest reproducible case, assign a fix to the owning worker, and have the reviewer rerun the relevant checks. Escalate destructive changes and permission gaps to the orchestrator.

## Keep a task ledger

Use a scratch file such as `work/agent-ledger.md`. Give each item a unique ID and keep the newest verified state visible.

| ID | Step | Owner | Status | Files or contract | Command and result | Blocker or next action |
|---|---|---|---|---|---|---|
| LKH-01 | 4–5 | Data pipeline | Implemented | Silver/Gold schema, portfolio export | Record the integrated demo result here | Confirm counts and Gold view |
| WH-01 | 6 | Platform + analytics | Pending cloud verification | Glue registrations and dbt marts | Record parse and live Athena results separately | Approved AWS access |

Use **pending**, **implemented**, **locally verified**, or **cloud verified** for milestone status. Add a blocker and scope to the relevant entry. A handoff should include the next exact command and enough evidence to resume without rerunning finished work.

## Copy-paste startup prompt

```text
Run the ReconIQ roadmap in C:/Projects/ReconIQ using
docs/AGENT_WORKFLOW.md as the operating guide.

Act as orchestrator. Inventory Steps 1–14 and create work/agent-ledger.md.
Assign the planner and memory roles first. Run the three workers only
after giving each clear ownership, contracts and acceptance tests.
Use an independent reviewer before calling a milestone verified.

Start from the current Git and test state. Verify the existing local
Bronze-to-Gold flow before expanding cloud deployment. Use the guardrails
in the guide. Pause billable provisioning for explicit approval.

Finish with changed files, commands and results, local versus cloud
verification, and the remaining blockers.
```
