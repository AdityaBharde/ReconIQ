"""Run the private Delta layers in order for a single Bronze dataset."""
import argparse
import json
from pathlib import Path
from datetime import datetime, timezone
import sys

sys.path.insert(0, "/opt/bronze")
from main import NAME, ROOT, TABLE, session
from silver.main import Rules, process
from gold.main import run
from lakehouse.lineage import track

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=["silver", "gold", "all"])
    parser.add_argument("--rules")
    parser.add_argument("--gold-policy", type=Path)
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    args = parser.parse_args()
    if args.as_of and args.as_of.utcoffset() is None:
        parser.error("--as-of requires an explicit timezone")
    spark = session()
    try:
        silver = f"{ROOT}/silver/{NAME}"
        gold = f"{ROOT}/gold/{NAME}"
        sources = [f"{silver}/{name}" for name in ("payments", "settlements", "ledger")]
        quality = f"{silver}/quality"
        quarantine = f"{ROOT}/quarantine/{NAME}"
        outputs = [f"{gold}/{name}" for name in ("reconciled_transactions", "pending_transactions",
                   "exceptions", "financial_exposure", "daily_metrics", "reconciliation_history")]
        if args.stage in ("silver", "all"):
            with track("silver", [TABLE], [*sources, quality, quarantine]):
                process(spark, TABLE, silver, f"{ROOT}/checkpoints/silver/{NAME}", quarantine, quality,
                        Rules.load(args.rules) if args.rules else Rules())
        if args.stage in ("gold", "all"):
            with track("gold", sources, outputs):
                run(spark, silver, gold, as_of=args.as_of or datetime.now(timezone.utc),
                    policy=json.loads(args.gold_policy.read_text()) if args.gold_policy else None)
        print(json.dumps({"event": "lakehouse_completed", "stage": args.stage, "dataset": NAME}))
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
