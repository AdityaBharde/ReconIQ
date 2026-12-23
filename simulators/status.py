"""Read-only snapshot of the three independent sources."""
from simulators.common.database import connect


def main():
    with connect("payments") as db:
        total, success, failed = db.execute("""
            SELECT count(*), count(*) FILTER (WHERE status='SUCCESS'),
                   count(*) FILTER (WHERE status='FAILED') FROM payments
        """).fetchone()
        recent = db.execute("""
            SELECT count(*) FROM payments
            WHERE created_at > now() - interval '60 seconds'
        """).fetchone()[0]
    print(f"Payments {total:,}   Successful {success:,}   Failed {failed:,}")
    for name, table in [("bank", "settlements"), ("ledger", "ledger")]:
        with connect(name) as db:
            count, pending = db.execute(f"""
                SELECT count(*), (SELECT count(*) FROM pending) FROM {table}
            """).fetchone()
            print(f"{table.title()} {count:,}   Pending payments {pending:,}")
    print(f"Payments/sec over the last minute {recent / 60:.2f}")


if __name__ == "__main__":
    main()
