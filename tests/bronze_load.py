"""Run inside ingestion against a unique local test topic."""
import re
import sys

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

if __name__ == "__main__":
    topic = sys.argv[1]
    if not re.fullmatch(r"bronze-test-[a-f0-9]{12}", topic):
        raise ValueError("Expected a new isolated test topic")
    config = {"bootstrap.servers": "kafka:9092"}
    admin = AdminClient(config)
    admin.create_topics([NewTopic(topic, 3, 1, config={"retention.ms": "3600000"})])[topic].result()
    producer = Producer({**config, "enable.idempotence": True})
    failures = []

    def delivered(error, message):
        if error:
            failures.append(str(error))

    for i in range(100000):
        payload = [None, b"", b"\xff\x00{", b'{"same":1}', b'{"same":1}'][i % 5]
        producer.produce(topic, key=str(i // 5), value=payload,
                         headers=[("test", b"\x00\xfe")], on_delivery=delivered)
        producer.poll(0)
    if producer.flush(90) or failures:
        raise RuntimeError(f"Delivery failed: {failures[:2]}")
    print("Delivered 100000 records to", topic)
