CREATE TABLE checkpoint (
    singleton boolean PRIMARY KEY CHECK (singleton),
    last_seq bigint NOT NULL
);
INSERT INTO checkpoint VALUES (true, 0);

CREATE TABLE pending (
    transaction_id text PRIMARY KEY,
    amount numeric(14,2) NOT NULL,
    due_at timestamptz NOT NULL,
    copies smallint NOT NULL CHECK (copies IN (1,2))
);
CREATE INDEX pending_due ON pending(due_at);

CREATE TABLE ledger (
    ledger_id text PRIMARY KEY,
    transaction_id text NOT NULL,
    amount numeric(14,2) NOT NULL CHECK (amount > 0),
    entry_type text NOT NULL DEFAULT 'CREDIT',
    UNIQUE (transaction_id),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
