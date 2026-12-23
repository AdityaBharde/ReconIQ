import os
import time

from psycopg import sql

from check_connectors import SOURCES, api, database, lag, states


def reconcile(source):
    name = source["name"]
    config = dict(source["config"])
    table = config["table.include.list"].split(".")[1]
    with database(config) as db:
        if db.execute("SHOW wal_level").fetchone()[0] != "logical":
            raise RuntimeError("logical WAL required")
        identity = db.execute("SELECT relreplident FROM pg_class WHERE oid = %s::regclass",
                              (config["table.include.list"],)).fetchone()
        if identity != ("f",):
            db.execute("SET lock_timeout = '3s'")
            db.execute(sql.SQL("ALTER TABLE public.{} REPLICA IDENTITY FULL").format(
                sql.Identifier(table)))

    slot = lag(config)
    if not slot or not slot[0] or (slot[1] or 0) >= int(os.environ["WAL_WARN_BYTES"]):
        print("WARNING", name, "slot (active, WAL bytes)", slot)
    config["database.password"] = os.environ["PGPASSWORD"]
    path = "/" + name
    current = api(path + "/config") if name in api() else {}
    if any(current.get(k) != v for k, v in config.items()):
        api(path + "/config", "PUT", config)
        print("Configured", name)
        return
    status = states(name)
    if "FAILED" in status:
        print("Restarting failed tasks", name)
        api(path + "/restart?includeTasks=true&onlyFailed=true", "POST")


if __name__ == "__main__":
    while True:
        for source in SOURCES:
            try:
                reconcile(source)
            except Exception as exc:
                print(source["name"], "retrying in 15s:", exc)
        time.sleep(15)
