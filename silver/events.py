"""Strict versioned decoding for ReconIQ's Debezium envelopes."""

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, DecimalException
from pathlib import Path

KEYS = {"payments": "transaction_id", "settlements": "settlement_id", "ledger": "ledger_id"}
DEFAULT_STATUS = ("SUCCESS", "FAILED", "PENDING", "REFUNDED", "REVERSED", "SETTLED", "PARTIAL")


@dataclass(frozen=True)
class Rules:
    currencies: tuple = ("INR",)
    default_currency: str = "INR"
    methods: tuple = ("UPI", "CARD", "NETBANKING")
    statuses: tuple = DEFAULT_STATUS
    schema_versions: tuple = (1,)
    require_merchant: bool = True
    require_positive_amount: bool = True

    @classmethod
    def load(cls, path):
        rules = cls(**json.loads(Path(path).read_text(encoding="utf-8")))
        if rules.default_currency not in rules.currencies:
            raise ValueError("default_currency must be an accepted currency")
        if set(rules.schema_versions) - {1, 2} or not rules.schema_versions:
            raise ValueError("supported CDC schema versions are 1 and 2")
        return rules


def code(value, field, required=True):
    if value is None and not required:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError("invalid_" + field)
    return value.strip()


def money(value, field, positive):
    if isinstance(value, (bool, float)) or value is None:
        raise ValueError("invalid_" + field)
    try:
        parsed = Decimal(value)
        limit = Decimal("1000000000000000000")
        if not parsed.is_finite() or parsed < 0 or parsed >= limit or (positive and not parsed):
            raise ValueError("invalid_" + field)
        rounded = parsed.quantize(Decimal("0.01"))
        if rounded != parsed:
            raise ValueError("fractional_paise_" + field)
        return rounded
    except (DecimalException, TypeError):
        raise ValueError("invalid_" + field) from None


def timestamp(value, field):
    try:
        if type(value) is int:
            return datetime.fromtimestamp(value / 1000, timezone.utc)
        if isinstance(value, str):
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed.tzinfo is not None:
                return parsed.astimezone(timezone.utc)
    except (ValueError, OverflowError, OSError):
        pass
    raise ValueError("invalid_" + field)


def kafka_key(key):
    if key is None:
        return None
    key = bytes(key).decode()
    if key.startswith(("{", '"')):
        key = json.loads(key)
        if isinstance(key, dict):
            key = key.get("payload", key)
        if isinstance(key, dict):
            key = key.get("transaction_id")
    return code(key, "kafka_key")


def decode(topic, key, value, rules):
    table = next((name for name in KEYS if topic == "reconiq." + name), None)
    if table is None:
        raise ValueError("unknown_topic")
    if value is None:
        # A Kafka tombstone is a compaction marker. The CDC delete carries the before image.
        return dict(table=table, outcome="tombstone")
    envelope = json.loads(bytes(value), parse_float=Decimal)
    if not isinstance(envelope, dict):
        raise ValueError("invalid_envelope")
    envelope = envelope.get("payload", envelope)
    if not isinstance(envelope, dict):
        raise ValueError("invalid_envelope")
    version = envelope.get("schema_version", 1)
    if type(version) is not int or version not in rules.schema_versions:
        raise ValueError("unsupported_schema_version")
    operation = envelope.get("op")
    if operation not in ("c", "u", "d", "r"):
        raise ValueError("unsupported_operation")
    source = envelope.get("source")
    if not isinstance(source, dict) or source.get("table") != table or source.get("schema", "public") != "public":
        raise ValueError("invalid_source")
    lsn = source.get("lsn")
    if type(lsn) is not int or not 0 <= lsn < 2**63:
        raise ValueError("invalid_lsn")
    row = envelope.get("before" if operation == "d" else "after")
    if not isinstance(row, dict):
        raise ValueError("missing_row_image")
    source_id = code(row.get(KEYS[table]), "source_id")
    txn = code(row.get("transaction_id"), "transaction_id")
    if key is not None and txn != kafka_key(key):
        raise ValueError("kafka_key_mismatch")
    if operation == "u" and isinstance(envelope.get("before"), dict):
        before = envelope["before"]
        if any(before.get(name) is not None and before[name] != row.get(name)
               for name in (KEYS[table], "transaction_id")):
            raise ValueError("source_key_changed")
    fingerprint = json.dumps([source.get("db"), source.get("schema", "public"), table,
                              lsn, source.get("txId"), operation, row],
                             default=str, sort_keys=True, separators=(",", ":"))
    record = dict(table=table, source_id=source_id, transaction_id=txn, operation=operation,
                  source_lsn=lsn, is_deleted=operation == "d", outcome="accepted",
                  schema_version=version, event_id=hashlib.sha256(fingerprint.encode()).hexdigest(),
                  event_at=timestamp(source.get("ts_ms") or envelope.get("ts_ms"), "event_at"))
    if operation == "d":
        # Retire an old row even when a historical before image lacks a newly required field.
        return record
    default_currency = rules.default_currency if version == 1 else None
    currency = code(row.get("currency", default_currency), "currency").upper()
    if currency not in rules.currencies:
        raise ValueError("unsupported_currency")
    record.update(currency=currency, amount=money(row.get("amount"), "amount", rules.require_positive_amount),
                  created_at=timestamp(row.get("created_at"), "created_at"),
                  fee=money(row["fee"], "fee", False) if row.get("fee") is not None else None)
    status = code(row.get("status"), "status", required=table != "ledger")
    if status and status.upper() not in rules.statuses:
        raise ValueError("unsupported_status")
    record["status"] = status.upper() if status else None
    if table == "payments":
        method = code(row.get("payment_method"), "payment_method").upper()
        if method not in rules.methods:
            raise ValueError("unsupported_payment_method")
        record.update(payment_method=method, merchant_id=code(row.get("merchant_id"), "merchant_id",
                                                              required=rules.require_merchant),
                      merchant_name=code(row.get("merchant_name"), "merchant_name", required=False))
    if table == "ledger":
        record["entry_type"] = code(row.get("entry_type"), "entry_type").upper()
        if record["entry_type"] not in ("CREDIT", "DEBIT", "REFUND", "REVERSAL"):
            raise ValueError("unsupported_entry_type")
    if "copy_number" in row:
        copy = row["copy_number"]
        if type(copy) is not int or not 0 < copy < 2**31:
            raise ValueError("invalid_copy_number")
        record["copy_number"] = copy
    posting = code(row.get("posting_type", record.get("entry_type") or
                           ("PAYMENT" if table == "payments" else "SETTLEMENT")), "posting_type").upper()
    if posting not in ("PAYMENT", "SETTLEMENT", "CREDIT", "DEBIT", "REFUND", "REVERSAL"):
        raise ValueError("unsupported_posting_type")
    record["posting_type"] = posting
    return record
