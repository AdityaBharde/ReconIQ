"""Run a disposable, isolated portfolio batch. Never operates on the developer stack."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "work" / "portfolio"
PROJECT = "reconiq-demo-" + uuid.uuid4().hex[:10]


def compose(*args, capture=False):
    env = dict(os.environ, BRONZE_BUCKET="", BRONZE_TRIGGER="10 seconds",
               BRONZE_ACCESS_KEY_ID="", BRONZE_SECRET_ACCESS_KEY="", BRONZE_SESSION_TOKEN="")
    result = subprocess.run(["docker", "compose", "-p", PROJECT, *args], cwd=ROOT, env=env,
                            check=True, text=True, stdout=subprocess.PIPE if capture else None)
    return result.stdout.strip() if capture else None


def scalar(db, query):
    return int(compose("exec", "-T", db + "-db", "psql", "-U", "postgres", "-d", db,
                       "-Atc", query, capture=True))


def wait(check, seconds):
    deadline = time.monotonic() + seconds
    while not check():
        if time.monotonic() > deadline:
            raise TimeoutError("Source batch did not reach a consistent cutoff")
        time.sleep(3)


def run():
    start = time.monotonic()
    OUT.mkdir(parents=True, exist_ok=True)
    compose("up", "-d", "--build", "payment-gateway", "banking-system", "ledger-system",
            "ingestion", "bronze")
    wait(lambda: scalar("payments", "select count(*) from payments") >= 600, 300)
    compose("stop", "-t", "2", "payment-gateway")
    last = scalar("payments", "select max(seq) from payments")
    for db in ("bank", "ledger"):
        wait(lambda: scalar(db, "select last_seq from checkpoint") == last and
             scalar(db, "select count(*) from pending") == 0, 240)
    compose("exec", "-T", "ingestion", "python", "validate_events.py")
    counts = [scalar(db, "select count(*) from " + table) for db, table in
              [("payments", "payments"), ("bank", "settlements"), ("ledger", "ledger")]]
    compose("stop", "-t", "5", "connect")
    time.sleep(15)
    output = compose("run", "--rm", "--no-deps", "-T", "-v", f"{ROOT / 'portfolio'}:/report:ro",
                     "--entrypoint", "/opt/spark/bin/spark-submit", "bronze", "--master", "local[2]",
                     "/report/extract.py", *map(str, counts), capture=True)
    payload = next(line[7:] for line in output.splitlines() if line.startswith("REPORT "))
    report = json.loads(payload)
    report["duration"] = round(time.monotonic() - start)
    (OUT / "latest.json").write_text(json.dumps(report), encoding="utf-8")
    print("Verified source rows", counts, flush=True)


if __name__ == "__main__":
    try:
        run()
    except Exception:
        compose("logs", "--tail", "6", "bronze", "ingestion")
        raise
    finally:
        compose("down", "-v", "--remove-orphans")
