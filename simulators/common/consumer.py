import random
import time
from datetime import timedelta

from simulators.common.config import load
from simulators.common.database import connect


def schedule(system, row, delays):
    seq, txn, amount, status, scenario, created = row
    missing = "missing_settlement" if system == "bank" else "missing_ledger"
    if status != "SUCCESS" or scenario == missing:
        return None
    if scenario == system + "_mismatch":
        amount += random.randint(1, 50)
    copies = 2 if system == "bank" and scenario == "duplicate" else 1
    key = "delayed_bank" if system == "bank" and scenario == "delayed_settlement" else system
    due = created + timedelta(seconds=random.randint(*delays[key]))
    return txn, amount, due, copies


def ingest(source, target, system, delays):
    # Commit pending work and progress together, even for intentionally skipped rows.
    with target.transaction(), target.cursor() as cursor:
        last = cursor.execute("SELECT last_seq FROM checkpoint FOR UPDATE").fetchone()[0]
        rows = source.execute("""
            SELECT seq, transaction_id, amount, status, scenario, created_at
            FROM payments WHERE seq > %s ORDER BY seq LIMIT 500
        """, (last,)).fetchall()
        if rows:
            jobs = [schedule(system, row, delays) for row in rows]
            cursor.executemany("INSERT INTO pending VALUES (%s,%s,%s,%s)",
                               [job for job in jobs if job])
            cursor.execute("UPDATE checkpoint SET last_seq = %s", (rows[-1][0],))
        return len(rows)


def run(system, insert):
    delays = load()["delays"]
    with connect("payments") as source, connect(system) as target:
        source.execute("SET default_transaction_read_only = on")
        print(f"{system} ready")
        while True:
            count = ingest(source, target, system, delays)
            # A failed insert rolls back removal of the entire due batch.
            target.execute("""
                WITH due AS (
                    DELETE FROM pending WHERE transaction_id IN (
                        SELECT transaction_id FROM pending WHERE due_at <= now()
                        ORDER BY due_at LIMIT 500 FOR UPDATE SKIP LOCKED
                    ) RETURNING *
                )
            """ + insert)
            if count < 500:
                time.sleep(0.25)
