from simulators.common.consumer import run

INSERT = """
    INSERT INTO settlements (settlement_id, transaction_id, amount, copy_number)
    SELECT 'STL' || gen_random_uuid(), transaction_id, amount, n
    FROM due CROSS JOIN LATERAL generate_series(1, copies) AS n
"""

if __name__ == "__main__":
    run("bank", INSERT)
