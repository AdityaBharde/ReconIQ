import json
import time
from pathlib import Path
from urllib.request import Request, urlopen

import psycopg
from confluent_kafka import Consumer, TopicPartition

SOURCES = [json.loads(path.read_text()) for path in sorted(Path("/connect").glob("*.json"))]


def api(path="", method="GET", data=None):
    request = Request("http://connect:8083/connectors" + path,
                      json.dumps(data).encode() if data is not None else None,
                      {"Content-Type": "application/json"}, method=method)
    with urlopen(request, timeout=15) as response:
        return json.loads(response.read() or "null")


def database(config):
    return psycopg.connect(host=config["database.hostname"], user=config["database.user"],
                           dbname=config["database.dbname"], connect_timeout=5, autocommit=True)


def lag(config):
    with database(config) as db:
        return db.execute("""
            SELECT active, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint
            FROM pg_replication_slots WHERE slot_name = %s
        """, (config["slot.name"],)).fetchone()


def states(name):
    status = api("/" + name + "/status")
    return [status["connector"]["state"]] + [task["state"] for task in status["tasks"]]


def watermarks(consumer, topic):
    bounds = [consumer.get_watermark_offsets(TopicPartition(topic, i), timeout=10)
              for i in range(3)]
    return sum(high - low for low, high in bounds), sum(high for _, high in bounds)


def monitor():
    consumer = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "monitor",
                         "enable.auto.commit": False})
    failed = 0
    try:
        print("RECONIQ INGESTION | brokers", len(consumer.list_topics(timeout=10).brokers))
        topics = [src["config"]["transforms.route.replacement"] for src in SOURCES]
        initial = {topic: watermarks(consumer, topic)[1] for topic in topics}
        start = time.monotonic()
        time.sleep(3)
        for source, topic in zip(SOURCES, topics):
            status = states(source["name"])
            slot = lag(source["config"])
            count, high = watermarks(consumer, topic)
            rate = (high - initial[topic]) / (time.monotonic() - start)
            print(topic, status, "retained offsets", count, f"{rate:.1f}/s",
                  "slot (active, WAL bytes)", slot)
            failed += status != ["RUNNING", "RUNNING"] or not slot or not slot[0]
        print("Unhealthy connectors:", failed)
        return int(bool(failed))
    finally:
        consumer.close()


if __name__ == "__main__":
    try:
        raise SystemExit(monitor())
    except Exception as error:
        print("Ingestion check failed:", error)
        raise SystemExit(1)
