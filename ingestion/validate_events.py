"""One-off audit. Never polls source tables as part of ingestion."""
import argparse
import json
import time
from collections import Counter
from contextlib import contextmanager

from confluent_kafka import Consumer, TopicPartition
from psycopg import sql

from check_connectors import SOURCES, database

IDS = {"payments": "transaction_id", "settlements": "settlement_id", "ledger": "ledger_id"}


@contextmanager
def reader():
    consumer = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "reconiq-audit",
                         "enable.auto.commit": False, "auto.offset.reset": "error"})
    try:
        yield consumer
    finally:
        consumer.close()


def offsets(consumer, topic, end=False):
    return [TopicPartition(topic, i, consumer.get_watermark_offsets(
        TopicPartition(topic, i), timeout=10)[int(end)]) for i in range(3)]


def decode(message):
    if message.error():
        raise RuntimeError(message.error())
    event = json.loads(message.value())
    row = event["after"] or event["before"]
    table = event["source"]["table"]
    if message.topic() != "reconiq." + table or json.loads(message.key())["payload"] != row["transaction_id"]:
        raise ValueError("Unexpected topic or transaction key")
    return event, row


def identity(event):
    source = event["source"]
    row = event["after"] or event["before"]
    table = source["table"]
    return (source["db"], table, row[IDS[table]], event["op"], source["lsn"], source["txId"])


def audit(source, minutes, timeout):
    config = source["config"]
    table = config["table.include.list"].split(".")[1]
    topic = "reconiq." + table
    with database(config) as db:
        statement = sql.SQL("""
            SELECT {} FROM {} WHERE created_at >= now() - %s * interval '1 minute'
        """).format(sql.Identifier(IDS[table]), sql.Identifier(table))
        expected = {row[0] for row in db.execute(statement, (minutes,))}
    if not expected:
        raise RuntimeError(f"No source records in window for {topic}")
    missing = expected.copy()
    seen = set()
    counts = Counter()
    with reader() as consumer:
        consumer.assign(offsets(consumer, topic))
        deadline = time.monotonic() + timeout
        while missing and time.monotonic() < deadline:
            message = consumer.poll(0.5)
            if message is None:
                continue
            event, row = decode(message)
            key = row[IDS[table]]
            if key not in expected:
                continue
            token = identity(event)
            if token in seen:
                counts["replay"] += 1
                continue
            seen.add(token)
            counts[event["op"]] += 1
            if event["op"] in ("r", "c"):
                missing.discard(key)
    print(topic, "matched", len(expected) - len(missing), "of", len(expected), dict(counts))
    if missing:
        raise RuntimeError(f"{len(missing)} unmatched rows, example {next(iter(missing))}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=int, default=60)
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    for source in SOURCES:
        audit(source, args.minutes, args.timeout)
