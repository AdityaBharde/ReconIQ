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

CREATE TABLE settlements (
    settlement_id text PRIMARY KEY,
    transaction_id text NOT NULL,
    amount numeric(14,2) NOT NULL CHECK (amount > 0),
    status text NOT NULL DEFAULT 'SETTLED',
    copy_number smallint NOT NULL CHECK (copy_number IN (1,2)),
    UNIQUE (transaction_id, copy_number),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
