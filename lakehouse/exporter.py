"""Prometheus metrics for the running single-broker Compose deployment."""
import json
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from check_connectors import SOURCES, lag, states

PROGRESS = Path("/observability-data/observability/bronze.json")

def sample(source):
    config = source["config"]
    topic = config["transforms.route.replacement"]
    label = f'topic="{topic}"'
    result = []
    offsets = {}
    try:
        consumer = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "metrics",
                             "enable.auto.commit": False})
        try:
            for part in range(3):
                _, offsets[part] = consumer.get_watermark_offsets(TopicPartition(topic, part), timeout=3)
        finally:
            consumer.close()
        result += [f'reconiq_kafka_next_offset{{{label},partition="{part}"}} {offset}'
                   for part, offset in offsets.items()]
        result.append(f"reconiq_kafka_probe_up{{{label}}} 1")
    except Exception:
        result.append(f"reconiq_kafka_probe_up{{{label}}} 0")
    try:
        status = states(source["name"])
        result.append(f"reconiq_connector_running{{{label}}} {int(bool(status) and all(s == 'RUNNING' for s in status))}")
    except Exception:
        result.append(f"reconiq_connector_running{{{label}}} 0")
    try:
        slot = lag(config)
        result.append(f"reconiq_wal_slot_active{{{label}}} {int(bool(slot and slot[0]))}")
        if slot and slot[1] is not None:
            result.append(f"reconiq_wal_lag_bytes{{{label}}} {slot[1]}")
    except Exception:
        result.append(f"reconiq_wal_slot_active{{{label}}} 0")
    return result

def metrics():
    with ThreadPoolExecutor(max_workers=3) as pool:
        rows = [row for result in pool.map(sample, SOURCES) for row in result]
    try:
        progress = json.loads(PROGRESS.read_text())
        for name in ("rows_per_second", "processing_ms", "lag_offsets", "last_batch_timestamp"):
            if isinstance(progress.get(name), (int, float)):
                rows.append(f"reconiq_spark_{name} {progress[name]}")
    except (OSError, ValueError):
        pass
    return ("\n".join(rows) + "\n").encode()

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        body = metrics()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body)

if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 9108), Handler).serve_forever()
