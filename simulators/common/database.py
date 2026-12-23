import psycopg


def connect(name):
    return psycopg.connect(host=f"{name}-db", dbname=name, user="postgres",
                           autocommit=True, connect_timeout=5)
