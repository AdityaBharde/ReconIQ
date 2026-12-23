from simulators.common.consumer import run

INSERT = """
    INSERT INTO ledger (ledger_id, transaction_id, amount)
    SELECT 'LED' || gen_random_uuid(), transaction_id, amount FROM due
"""

if __name__ == "__main__":
    run("ledger", INSERT)
