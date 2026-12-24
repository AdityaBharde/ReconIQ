# Silver CDC processing

`silver.main.process` streams an append-only Bronze Delta table. It runs to the current end of
input by default. Pass `available_now=False` for continuous processing. Use one writer per
destination and give each new Kafka broker and Bronze table a separate Silver root, checkpoint,
quarantine table, and quality metrics table. Spark workers need the repository root on PYTHONPATH.

Each source table is keyed by its original primary identifier. The settlement ID and ledger ID
remain independent of the transaction ID. Silver stores exact amounts and fees in DECIMAL(20,2),
UTC timestamps, uppercase currency and transaction codes, optional merchant attributes, and the
Kafka position. Refund and reversal postings use positive magnitudes and explicit posting types.
The downstream reconciliation determines their sign.

CDC create, update, and snapshot events replace older state. Updates to source IDs or transaction
IDs are rejected. This keeps one stable Kafka partition for each transaction within a topic.
A delete keeps a tombstone in Silver with the latest available financial values. Events with
an older PostgreSQL log sequence number cannot recreate a deleted record. Live events beat
snapshots at the same source position. Kafka offset orders events inside that position.
Kafka null tombstones are audit-only markers because the delete already supplies a before image.

Validation recognizes the fixed current source projection. It tolerates additive fields outside the
projection, rejects unsupported schema versions, and checks amount scale, accepted currency,
status and method codes, IDs, source positions, and timestamps. The default supports version 1.
Version 1 defaults missing currency to INR. Version 2 requires the producer to supply currency.
Enable version 2 explicitly after testing the producer upgrade. Use
`Rules.load(path)` or `--rules path` for a JSON override such as `{"schema_versions":[1,2]}`.
Replay Bronze through a fresh, isolated checkpoint and output root when changing validation rules.

Each observed Kafka position receives one durable audit result. Repeated transport positions retain
their physical copy count. Debezium replays at different positions share an event ID, preventing a
second state transition. Quarantine stores the original invalid payload and a machine-readable
reason. The audit table preserves CDC lineage for accepted rows and rejection counts. Write access
to quarantine and audit paths belongs only to the ingestion pipeline. The publish step should
select sanitized aggregate metrics.

State and quarantine merges finish before the audit merge. If processing fails before completion,
the streaming checkpoint retries the microbatch and the merges remain idempotent. The per-table
Delta transactions are independently visible. Start downstream reconciliation after the Silver
query completes for a bounded batch.

Run the decoder checks with `python -m unittest tests.silver_checks`. Run the end-to-end Delta check
with `spark-submit tests/silver_delta.py` in the existing Bronze Spark image with the repository
mounted and its root on PYTHONPATH.
