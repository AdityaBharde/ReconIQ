"""Print Athena engine 3 DDL that registers native Delta Lake tables in Glue."""
import argparse
import re

TABLES = {
    "silver": ("payments", "settlements", "ledger"),
    "gold": ("reconciled_transactions", "pending_transactions", "exceptions",
             "financial_exposure", "daily_metrics", "reconciliation_history"),
}


def statements(bucket, database, dataset="events", prefix=""):
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError("Expected an S3 bucket name")
    if not re.fullmatch(r"[a-z][a-z0-9_]*", database):
        raise ValueError("Expected a lowercase Glue database identifier")
    if prefix and not re.fullmatch(r"[a-zA-Z0-9_-]+(?:/[a-zA-Z0-9_-]+)*", prefix):
        raise ValueError("Expected a relative S3 prefix")
    if not re.fullmatch(r"[a-zA-Z0-9]+(?:-[a-zA-Z0-9]+)*", dataset):
        raise ValueError("Expected a ReconIQ dataset name")
    root = f"s3://{bucket}/" + (f"{prefix}/" if prefix else "")
    yield f"CREATE DATABASE IF NOT EXISTS {database};"
    for layer, tables in TABLES.items():
        for name in tables:
            yield (f"CREATE EXTERNAL TABLE `{database}`.`{layer}_{name}`\n"
                   f"LOCATION '{root}{layer}/{dataset}/{name}/'\n"
                   "TBLPROPERTIES ('table_type' = 'DELTA');")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--database", default="reconiq_lake")
    parser.add_argument("--dataset", default="events")
    parser.add_argument("--prefix", default="")
    args = parser.parse_args()
    try:
        print("\n\n".join(statements(args.bucket, args.database, args.dataset, args.prefix)))
    except ValueError as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
