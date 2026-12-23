import random
import time
from datetime import datetime
from decimal import Decimal
from uuid import uuid4
from zoneinfo import ZoneInfo

from faker import Faker

from simulators.common.config import load, rate
from simulators.common.database import connect


def payment(config, merchants):
    success = random.random() * 100 >= config["failure_percent"]
    weights = config["scenarios"]
    scenario = random.choices(list(weights), list(weights.values()))[0] if success else "failed"
    if scenario == "amount_mismatch":
        scenario = random.choice(["bank_mismatch", "ledger_mismatch"])
    merchant = random.choice(merchants)
    method = "UNKNOWN" if scenario == "invalid" else random.choice(["UPI", "UPI", "CARD", "NETBANKING"])
    amount = Decimal(round(random.lognormvariate(6.8, 1.1) * 100)).scaleb(-2)
    return ("TXN" + uuid4().hex, *merchant, max(Decimal("1"), amount), method,
            "SUCCESS" if success else "FAILED", scenario)


def main():
    config = load()
    fake = Faker("en_IN")
    fake.seed_instance(42)
    merchants = [(f"M{i:03}", fake.company()) for i in range(1, 101)]
    zone = ZoneInfo("Asia/Kolkata")
    with connect("payments") as db:
        # Keep sequence allocation in commit order for both readers.
        if not db.execute("SELECT pg_try_advisory_lock(1001)").fetchone()[0]:
            raise RuntimeError("Gateway already running")
        print("Payment gateway ready")
        previous = time.monotonic()
        budget = 0
        while True:
            time.sleep(0.1)
            now = time.monotonic()
            budget += (now - previous) * rate(config, datetime.now(zone).hour)
            previous = now
            count = min(int(budget), 500)
            if count:
                with db.transaction(), db.cursor() as cursor:
                    cursor.executemany("""
                        INSERT INTO payments (transaction_id, merchant_id, merchant_name,
                            amount, payment_method, status, scenario)
                        VALUES (%s,%s,%s,%s,%s,%s,%s)
                    """, [payment(config, merchants) for _ in range(count)])
                budget -= count


if __name__ == "__main__":
    main()
