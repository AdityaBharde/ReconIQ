"""Materialize Gold decisions and reporting tables from Silver Delta current state."""

import argparse
from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import Window, functions as F

MONEY = "decimal(20,2)"
NEGATIVE = ("REFUND", "REFUNDED", "REVERSAL", "REVERSED", "DEBIT")


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-root", required=True)
    parser.add_argument("--gold-root", required=True)
    parser.add_argument("--as-of", help="UTC cut-off with explicit timezone")
    parser.add_argument("--sla-hours", type=int, default=24)
    parser.add_argument("--fee", type=Decimal, default=Decimal("0"))
    parser.add_argument("--tolerance", type=Decimal, default=Decimal("0"))
    return parser.parse_args()


def effective_time(as_of):
    if isinstance(as_of, str):
        as_of = datetime.fromisoformat(as_of.replace("Z", "+00:00"))
    if as_of is not None and as_of.utcoffset() is None:
        raise ValueError("Reconciliation cut-off requires a timezone")
    return (as_of or datetime.now(timezone.utc)).astimezone(timezone.utc)


def aggregate_postings(rows, label):
    signed = F.when(F.upper("posting_type").isin(*NEGATIVE), -F.abs("amount")).otherwise(F.col("amount"))
    duplicate = F.col("copy_number") > 1 if "copy_number" in rows.columns else F.lit(False)
    return rows.groupBy("transaction_id").agg(
        F.sum(signed).cast(MONEY).alias(label + "_amount"),
        F.count("*").alias(label + "_count"),
        F.min(signed).cast(MONEY).alias(label + "_min"),
        F.max(signed).cast(MONEY).alias(label + "_max"),
        F.sort_array(F.collect_set("currency")).alias(label + "_currencies"),
        F.sort_array(F.collect_set("source_id")).alias(label + "_ids"),
        F.sort_array(F.collect_set("event_id")).alias(label + "_events"),
        F.sum(F.when(duplicate, 1).otherwise(0)).alias(label + "_duplicates"),
    )


def decide(payments, settlements, ledger, as_of, policy):
    fee = Decimal(str(policy.get("fee", 0)))
    tolerance = Decimal(str(policy.get("tolerance", 0)))
    sla_hours = policy.get("sla_hours", 24)
    if (not fee.is_finite() or not tolerance.is_finite()
            or fee < 0 or tolerance < 0 or type(sla_hours) is not int or not 0 <= sla_hours <= 8760):
        raise ValueError("Fee and tolerance must be nonnegative and SLA must be 0ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â€šÂ¬Ã…â€œ8760 whole hours")
    timestamp = F.lit(as_of).cast("timestamp")
    payment_count = payments.groupBy("transaction_id").agg(F.count("*").alias("payment_count"))
    order = Window.partitionBy("transaction_id").orderBy(F.col("event_at").desc(), F.col("source_id").asc())
    payment_rows = payments.withColumn("_rank", F.row_number().over(order)).filter("_rank = 1").select(
        "transaction_id", "merchant_id", "payment_method", "currency", "amount",
        F.col("created_at").alias("payment_at"), F.col("status").alias("payment_status"),
        F.col("event_id").alias("payment_event"),
    )
    output = (payment_rows.join(payment_count, "transaction_id")
              .join(aggregate_postings(settlements, "settlement"), "transaction_id", "full")
              .join(aggregate_postings(ledger, "ledger"), "transaction_id", "full")
              .fillna(0, subset=["payment_count", "settlement_count", "ledger_count",
                                "settlement_duplicates", "settlement_amount", "ledger_amount"]))
    absent_payment = F.col("payment_count") == 0
    failed = F.upper("payment_status") == "FAILED"
    gateway_pending = F.upper("payment_status") == "PENDING"
    reversed_payment = F.upper("payment_status").isin("REFUNDED", "REVERSED")
    has_posting = (F.col("settlement_count") + F.col("ledger_count")) > 0
    awaiting_bank = F.col("settlement_count") == 0
    awaiting_ledger = F.col("ledger_count") == 0
    empty = F.array().cast("array<string>")
    currency = F.coalesce("currency",
                          F.element_at(F.concat(F.coalesce("settlement_currencies", empty),
                                                F.coalesce("ledger_currencies", empty)), 1))
    output = (output.withColumn("currency", currency)
              .withColumn("payment_date", F.to_date("payment_at"))
              .withColumn("due_at", F.col("payment_at") + F.expr(f"INTERVAL {sla_hours} HOURS"))
              .withColumn("evaluated_at", timestamp)
              .withColumn("expected_amount", F.when(reversed_payment | failed, F.lit(0))
                          .otherwise(F.col("amount")).cast(MONEY))
              .withColumn("expected_bank", F.when(reversed_payment | failed, F.lit(0))
                          .otherwise(F.greatest(F.lit(0), F.col("expected_amount") - F.lit(fee))).cast(MONEY)))
    full_copies = ((F.col("settlement_count") > 1) & (F.col("expected_bank") > 0)
                   & (F.col("settlement_min") == F.col("expected_bank"))
                   & (F.col("settlement_max") == F.col("expected_bank")))
    mixed_currency = (F.size(F.array_except(F.coalesce("settlement_currencies", empty), F.array("currency"))) > 0) | (
        F.size(F.array_except(F.coalesce("ledger_currencies", empty), F.array("currency"))) > 0)
    gap_bank = F.abs(F.col("expected_bank") - F.col("settlement_amount"))
    gap_ledger = F.abs(F.col("expected_amount") - F.col("ledger_amount"))
    short = (F.col("settlement_amount") < F.col("expected_bank") - F.lit(tolerance)) | (
        F.col("ledger_amount") < F.col("expected_amount") - F.lit(tolerance))
    before_sla = timestamp < F.col("due_at")
    reasons = [
        (absent_payment, "exception", "ORPHAN_POSTING", "Posting has no visible gateway payment"),
        (F.col("payment_count") > 1, "exception", "DUPLICATE_PAYMENT", "Multiple payment rows share the transaction ID"),
        (mixed_currency, "exception", "CURRENCY_MISMATCH", "Posting currency differs from gateway currency"),
        (failed & has_posting, "exception", "FAILED_PAYMENT_POSTING", "Failed gateway payment has a financial posting"),
        (failed, "excluded", "PAYMENT_FAILED", "Gateway rejected the payment"),
        (gateway_pending & before_sla, "pending", "GATEWAY_PENDING", "Gateway payment still awaits confirmation"),
        (gateway_pending, "exception", "GATEWAY_SLA_EXCEEDED", "Gateway did not confirm the payment within the SLA"),
        ((F.col("settlement_duplicates") > 0) | full_copies, "exception", "DUPLICATE_SETTLEMENT",
         "Bank flagged a copy or posted the full amount repeatedly"),
        (reversed_payment & ~awaiting_bank & ~awaiting_ledger & (gap_bank == 0) & (gap_ledger == 0),
         "matched", "NET_ZERO_REVERSAL", "Signed bank and ledger entries net to zero"),
        (~reversed_payment & ~awaiting_bank & ~awaiting_ledger & (gap_bank <= tolerance) & (gap_ledger <= tolerance),
         "matched", "POSTINGS_MATCH", "Bank and ledger totals match the configured fee and tolerance"),
        (before_sla & (awaiting_bank | awaiting_ledger | short | reversed_payment),
         "pending", "SETTLEMENT_WINDOW_OPEN", "A posting is missing or incomplete before the SLA cut-off"),
        (awaiting_bank, "exception", "MISSING_SETTLEMENT", "Settlement is absent after the SLA cut-off"),
        (awaiting_ledger, "exception", "MISSING_LEDGER", "Ledger entry is absent after the SLA cut-off"),
        (reversed_payment, "exception", "REVERSAL_IMBALANCE", "Refund or reversal legs do not net to zero"),
        (gap_bank > tolerance, "exception", "BANK_AMOUNT_MISMATCH", "Settlement total is outside tolerance"),
    ]
    def decision(outcome, rule, reason):
        return F.struct(F.lit(outcome).alias("outcome"), F.lit(rule).alias("rule"), F.lit(reason).alias("reason"))
    rule_expr = F.when(reasons[0][0], decision(*reasons[0][1:]))
    for condition, *fields in reasons[1:]:
        rule_expr = rule_expr.when(condition, decision(*fields))
    output = output.withColumn("_decision", rule_expr.otherwise(
        decision("exception", "LEDGER_AMOUNT_MISMATCH", "Ledger total is outside tolerance")))
    output = output.select("*", "_decision.*").drop("_decision")
    output = output.withColumn("exposure", F.when(F.col("outcome").isin("matched", "excluded"), F.lit(0))
        .when(mixed_currency, F.lit(None))
        .otherwise(F.greatest(gap_bank, gap_ledger, F.abs("settlement_amount") * absent_payment.cast("int"),
                              F.abs("ledger_amount") * absent_payment.cast("int"))).cast(MONEY))
    return output.withColumn("decision_fingerprint", F.sha2(F.to_json(F.struct(
        "payment_event", "settlement_events", "ledger_events", "outcome", "rule", "due_at",
        "expected_bank", "expected_amount", F.lit(tolerance).alias("tolerance"))), 256))


def run(spark, silver_root, gold_root, as_of=None, policy=None):
    """Evaluate current Silver rows and retry unresolved decisions on each scheduled invocation."""
    delta = spark._jvm.io.delta.tables.DeltaTable

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    as_of = effective_time(as_of)
    tables = [
        spark.read.format("delta").load(f"{silver_root.rstrip('/')}/{table}").filter(~F.col("is_deleted"))
        for table in ("payments", "settlements", "ledger")
    ]
    gold_root = gold_root.rstrip("/")
    history_path = f"{gold_root}/reconciliation_history"
    decisions = decide(*tables, as_of, policy or {})
    if delta.isDeltaTable(spark._jsparkSession, history_path):
        history = spark.read.format("delta").load(history_path)
        recent = Window.partitionBy("transaction_id").orderBy(F.col("decision_sequence").desc())
        previous = history.withColumn("_rank", F.row_number().over(recent)).filter("_rank = 1").select(
            "transaction_id", F.col("decision_id").alias("previous_id"),
            F.col("decision_fingerprint").alias("previous_fingerprint"),
            F.col("outcome").alias("previous_outcome"), F.col("evaluated_at").alias("previous_time"),
            F.col("decision_sequence").alias("previous_sequence"))
        if previous.filter(F.col("previous_time") > F.lit(as_of)).limit(1).count():
            raise ValueError("Cut-off predates a committed decision")
        # A deleted payment with no remaining posting still needs a current outcome.
        gone = history.join(previous.select("previous_id"), history.decision_id == previous.previous_id).select(history["*"])
        gone = gone.join(decisions.select("transaction_id"), "transaction_id", "left_anti")
        gone = (gone.drop("decision_id", "resolved", "decision_sequence").withColumn("evaluated_at", F.lit(as_of))
                .withColumn("exposure", F.lit(0).cast(MONEY)).withColumn("outcome", F.lit("excluded"))
                .withColumn("rule", F.lit("SOURCE_REMOVED")).withColumn("reason", F.lit("Source removed all corresponding rows"))
                .withColumn("decision_fingerprint", F.sha2(F.concat(F.lit("removed:"), "transaction_id"), 256)))
        decisions = decisions.unionByName(gone)
        decisions = decisions.join(previous, "transaction_id", "left").filter(
            ~F.col("decision_fingerprint").eqNullSafe(F.col("previous_fingerprint")))
    else:
        decisions = decisions.withColumn("previous_id", F.lit(None).cast("string")).withColumn(
            "previous_outcome", F.lit(None).cast("string")).withColumn(
                "previous_sequence", F.lit(None).cast("long"))
    changes = (decisions.withColumn("decision_id", F.sha2(F.to_json(F.struct(
        "transaction_id", "previous_id", "decision_fingerprint")), 256))
        .withColumn("resolved", F.coalesce((F.col("outcome") == "matched") &
                                            F.col("previous_outcome").isin("pending", "exception"), F.lit(False)))
        .withColumn("decision_sequence", F.coalesce("previous_sequence", F.lit(0)) + 1)
        .drop("previous_sequence", "previous_id", "previous_outcome", "previous_fingerprint", "previous_time"))
    # Materialize before merging, as the merge target also supplies previous decisions.
    changes = changes.persist()
    try:
        changes.count()
        if delta.isDeltaTable(spark._jsparkSession, history_path):
            changes.createOrReplaceTempView("gold_changes")
            target = history_path.replace("`", "``")
            try:
                spark.sql(f"""
                    MERGE INTO delta.`{target}` old USING gold_changes new
                    ON old.decision_id = new.decision_id
                    WHEN NOT MATCHED THEN INSERT *
                """)
            finally:
                spark.catalog.dropTempView("gold_changes")
        else:
            changes.write.format("delta").save(history_path)
    finally:
        changes.unpersist()
    history = spark.read.format("delta").load(history_path)
    recent = Window.partitionBy("transaction_id").orderBy(F.col("decision_sequence").desc())
    current = history.withColumn("_rank", F.row_number().over(recent)).filter("_rank = 1").drop("_rank")
    metrics = current.groupBy("payment_date", "currency").agg(
        F.count("*").alias("transactions"),
        F.count_if(F.col("outcome") == "matched").alias("matched"),
        F.count_if(F.col("outcome") == "pending").alias("pending"),
        F.count_if(F.col("outcome") == "exception").alias("exceptions"),
        F.count_if(F.col("outcome") == "excluded").alias("excluded"),
        F.count_if(F.col("payment_count") > 0).alias("payment_transactions"),
        F.count_if((F.col("payment_count") > 0) & (F.col("outcome") != "excluded")).alias("eligible"),
        F.count_if(F.col("resolved")).alias("resolved_transactions"),
        F.sum("exposure").cast(MONEY).alias("exposure"),
        F.count_if(F.col("exposure").isNull()).alias("unquantified_transactions"),
    ).withColumn("match_rate", F.try_divide("matched", "eligible"))
    outputs = {
        "reconciled_transactions": current,
        "pending_transactions": current.filter("outcome = 'pending'"),
        "exceptions": current.filter("outcome = 'exception'"),
        "daily_metrics": metrics,
        "financial_exposure": metrics.select("payment_date", "currency", "exposure", "pending",
                                              "exceptions", "unquantified_transactions"),
    }
    current.persist()
    try:
        for name, rows in outputs.items():
            rows.write.format("delta").mode("overwrite").save(f"{gold_root}/{name}")
    finally:
        current.unpersist()


def main():
    from bronze.main import session
    args = arguments()
    spark = session()
    try:
        run(spark, args.silver_root, args.gold_root, args.as_of, vars(args))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
