import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal

KEYS = {"payments": "transaction_id", "settlements": "settlement_id", "ledger": "ledger_id"}


def reconcile(events, expected):
    tables = {name: {} for name in KEYS}
    latency = []
    for topic, payload, delay in events:
        table = topic.split(".")[1]
        event = json.loads(payload)
        if event["op"] not in ("c", "r"):
            raise ValueError("Demo expects append-only sources")
        row = event["after"]
        key = row[KEYS[table]]
        if tables[table].setdefault(key, row) != row:
            raise ValueError("Conflicting replay")
        latency.append(delay)
    if [len(t) for t in tables.values()] != expected or not latency:
        raise ValueError("Delta and source row counts differ")
    grouped = defaultdict(lambda: [[], []])
    payments = tables["payments"]
    for i, name in enumerate(("settlements", "ledger")):
        for row in tables[name].values():
            txn = row["transaction_id"]
            if payments[txn]["status"] != "SUCCESS":
                raise ValueError("Posting on failed payment")
            grouped[txn][i].append(Decimal(row["amount"]))
    issues = Counter()
    results = []
    for txn, payment in sorted(payments.items()):
        if payment["status"] == "FAILED":
            continue
        bank, ledger = grouped[txn]
        amount = Decimal(payment["amount"])
        if payment["payment_method"] not in ("CARD", "UPI", "NETBANKING"):
            result = "Invalid method"
        elif not bank:
            result = "Missing settlement"
        elif len(bank) > 1:
            result = "Duplicate settlement"
        elif not ledger:
            result = "Missing ledger"
        elif bank != [amount]:
            result = "Bank mismatch"
        elif ledger != [amount]:
            result = "Ledger mismatch"
        else:
            result = "Matched"
        issues[result] += 1
        results.append([txn[:13], str(amount), list(map(str, bank)), list(map(str, ledger)), result])
    if not results:
        raise ValueError("No successful payments")
    return dict(at=datetime.now(timezone.utc).isoformat(), counts=expected, rows=results,
                events=len(latency), replays=len(latency)-sum(expected), issues=issues,
                p95=sorted(latency)[(95*len(latency)-1)//100])
