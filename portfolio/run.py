"""Run a disposable, isolated portfolio batch. Never operates on the developer stack."""
import json
import os
from pathlib import Path
import subprocess
import re
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "work" / "portfolio"
PROJECT = "reconiq-demo-" + uuid.uuid4().hex[:10]


def settings(source):
    config = dict(BRONZE_TOPICS="reconiq.payments,reconiq.settlements,reconiq.ledger",
                  BRONZE_BUCKET="", BRONZE_DATASET="events", BRONZE_TRIGGER="10 seconds",
                  BRONZE_ACCESS_KEY_ID="", BRONZE_SECRET_ACCESS_KEY="", BRONZE_SESSION_TOKEN="")
    role = source.get("PORTFOLIO_ROLE", "")
    if role:
        match = re.fullmatch(r"arn:aws:iam::(\d{12}):role/reconiq-bronze-([a-z]+-[a-z]+-\d+)", role)
        if not match:
            raise ValueError("Use Terraform's writer_role output")
        account, region = match.groups()
        run, attempt = source["GITHUB_RUN_ID"], source["GITHUB_RUN_ATTEMPT"]
        if not (run.isdecimal() and attempt.isdecimal()):
            raise ValueError("Invalid Actions run")
        config.update(BRONZE_BUCKET=f"reconiq-{account}-{region}", BRONZE_REGION=region,
                      BRONZE_DATASET=f"portfolio-{run}-{attempt}", BRONZE_TRIGGER="30 seconds")
        for field in ("ACCESS_KEY_ID", "SECRET_ACCESS_KEY", "SESSION_TOKEN"):
            if not source.get("AWS_" + field):
                raise ValueError("Missing temporary OIDC credentials")
            config["BRONZE_" + field] = source["AWS_" + field]
    return config


def compose(*args, capture=False):
    env = dict(os.environ, **settings(os.environ))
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
    if os.getenv("PORTFOLIO_ROLE"):
        print("Restarting Spark with the same S3 checkpoint", flush=True)
        compose("restart", "-t", "5", "bronze")
        time.sleep(45)
    else:
        time.sleep(15)
    extra = []
    if os.getenv("PORTFOLIO_GOLD") == "true":
        extra = ["-e", "PORTFOLIO_GOLD=true", "-e", "PYTHONPATH=/opt/reconiq",
                 "-v", f"{ROOT}:/opt/reconiq:ro"]
    output = compose("run", "--rm", "--no-deps", "-T", "-v", f"{ROOT / 'portfolio'}:/report:ro",
                     *extra, "--entrypoint", "/opt/spark/bin/spark-submit", "bronze", "--master", "local[2]",
                     "/report/extract.py", *map(str, counts), capture=True)
    print(next(line for line in output.splitlines() if line.startswith('{"kafka":')), flush=True)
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
