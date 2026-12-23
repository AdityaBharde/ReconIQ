CREATE TABLE payments (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id text UNIQUE NOT NULL,
    merchant_id text NOT NULL,
    merchant_name text NOT NULL,
    amount numeric(14,2) NOT NULL CHECK (amount > 0),
    payment_method text NOT NULL,
    status text NOT NULL CHECK (status IN ('SUCCESS','FAILED')),
    scenario text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
