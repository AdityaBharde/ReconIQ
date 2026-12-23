"""Reconcile exact paise, keeping source entries distinct from transport replays."""
import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal

KEYS = {"payments": "transaction_id", "settlements": "settlement_id", "ledger": "ledger_id"}


def classify(payment, bank, ledger):
    if payment["status"] == "FAILED":
        if bank or ledger:
            raise ValueError("Posting on failed payment")
        return "Failed"
    if payment["method"] not in ("CARD", "UPI", "NETBANKING"):
        return "Invalid method"
    if not bank:
        return "Missing settlement"
    if len(bank) > 1:
        return "Duplicate settlement"
    if not ledger:
        return "Missing ledger"
    if bank[0]["amount"] != payment["amount"]:
        return "Bank mismatch"
    if ledger[0]["amount"] != payment["amount"]:
        return "Ledger mismatch"
    return "Matched"


def reconcile(events, expected):
    tables = {name: {} for name in KEYS}
    latency = []
    for topic, payload, delay, *metadata in events:
        table = topic.split(".")[1]
        event = json.loads(payload)
        if event["op"] not in ("c", "r"):
            raise ValueError("Demo expects append-only sources")
        row = event["after"]
        key = row[KEYS[table]]
        record = tables[table].setdefault(key, (row, []))
        if record[0] != row:
            raise ValueError("Conflicting replay")
        if metadata:
            partition, offset, kafka, delta = metadata
            record[1].append(dict(op=event["op"], cdc=event.get("ts_ms"), partition=partition,
                                  offset=offset, kafka=kafka, delta=delta))
        latency.append(delay)
    if [len(t) for t in tables.values()] != expected or not latency:
        raise ValueError("Delta and source row counts differ")
    groups = defaultdict(lambda: [[], [], []])
    for index, (table, records) in enumerate(tables.items()):
        for key, (row, deliveries) in records.items():
            paise = Decimal(row["amount"]) * 100
            if paise != int(paise):
                raise ValueError("Fractional paise")
            entry = dict(id=key[:13], amount=int(paise), created=row.get("created_at"),
                         deliveries=sorted(deliveries, key=lambda d: d["offset"]))
            if index == 0:
                entry.update(status=row["status"], method=row["payment_method"])
            groups[row["transaction_id"]][index].append(entry)
    issues = Counter()
    results = []
    for payments, bank, ledger in groups.values():
        if len(payments) != 1:
            raise ValueError("Orphan posting")
        payment = payments[0]
        outcome = classify(payment, bank, ledger)
        issues[outcome] += 1
        results.append(dict(payment=payment, bank=bank, ledger=ledger, result=outcome))
    if not results:
        raise ValueError("Empty batch")
    results.sort(key=lambda r: r["payment"]["created"] or "", reverse=True)
    return dict(at=datetime.now(timezone.utc).isoformat(), counts=expected, rows=results,
                events=len(latency), replays=len(latency)-sum(expected), issues=issues,
                p95=sorted(latency)[(95*len(latency)-1)//100])
