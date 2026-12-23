"""Seed and recover a synthetic Kafka broker on separate runners using one S3 checkpoint."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

from portfolio.run import settings

folder = Path("work/recovery").resolve()


def run(phase):
    env = dict(os.environ, **settings(os.environ))
    if os.getenv("GITHUB_ACTIONS") and not env["BRONZE_BUCKET"]:
        raise RuntimeError("Set BRONZE_ROLE_ARN first")
    folder.mkdir(parents=True, exist_ok=True)
    marker = folder / "test-id"
    if phase == "seed":
        marker.write_text("bronze-test-" + os.urandom(6).hex())
    name = marker.read_text()
    if not re.fullmatch("bronze-test-[0-9a-f]{12}", name):
        raise ValueError("Invalid fixture ID")
    env.update(BRONZE_TOPICS=name, BRONZE_DATASET=name, BRONZE_TRIGGER="2 minutes" if phase == "seed" else "15 seconds")

    def dc(*args, capture=False):
        return subprocess.run(["docker", "compose", "-p", name, *args], check=True, env=env,
                              stdout=subprocess.PIPE if capture else None, text=True).stdout

    def archive(mode):
        dc("run", "--rm", "--no-deps", "-T", "--user", "0", "-v", f"{folder}:/fixture",
           "--entrypoint", "tar", "kafka", "-C", "/var/lib/kafka/data", mode, "/fixture/broker.tgz",
           *(["."] if phase == "seed" else []))

    def wait_batch(minimum):
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            for line in dc("logs", "--no-log-prefix", "bronze", capture=True).splitlines():
                if line.startswith('{"batch":'):
                    progress = json.loads(line)
                    if phase == "recover" and progress["batch"] == 0:
                        raise RuntimeError("Checkpoint not resumed")
                    if progress["batch"] >= minimum and progress["rows"]:
                        print(progress, flush=True)
                        return
            time.sleep(3)
        raise TimeoutError("Spark did not commit the expected batch")

    try:
        dc("build", "bronze", "ingestion")
        if phase == "recover":
            archive("-xzf")
        dc("up", "-d", "--wait", "kafka")
        if phase == "seed":
            dc("run", "--rm", "--no-deps", "-T", "ingestion", "python", "/tests/bronze_load.py", name)
        dc("up", "-d", "--no-deps", "bronze")
        if phase == "seed":
            wait_batch(0)
            dc("kill", "bronze")
            dc("stop", "-t", "30", "kafka")
            archive("-czf")
        else:
            wait_batch(1)
            dc("run", "--rm", "--no-deps", "-T", "bronze", "audit", "100000")
    finally:
        if phase == "seed" and not env["BRONZE_BUCKET"]:
            dc("down")
            subprocess.run(["docker", "volume", "rm", name + "_kafka-data"], check=True)
        else:
            dc("down", "-v")


if __name__ == "__main__":
    if sys.argv[1:] not in (["seed"], ["recover"]):
        raise SystemExit("Use seed or recover")
    run(sys.argv[1])
