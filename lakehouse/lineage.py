"""Emit OpenLineage job and dataset events when a collector is configured."""
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
import uuid

def dataset(uri):
    path = urlsplit(uri)
    return {"namespace": f"{path.scheme}://{path.netloc}", "name": path.path.lstrip("/")}

@contextmanager
def track(name, inputs, outputs):
    endpoint = os.getenv("OPENLINEAGE_URL")
    run_id = str(uuid.uuid4())
    def emit(event_type):
        event = {"eventType": event_type, "eventTime": datetime.now(timezone.utc).isoformat(),
                 "run": {"runId": run_id}, "job": {"namespace": "reconiq", "name": name},
                 "producer": "https://github.com/AdityaBharde/ReconIQ",
                 "schemaURL": "https://openlineage.io/spec/1-0-5/OpenLineage.json#/definitions/RunEvent",
                 "inputs": [dataset(uri) for uri in inputs],
                 "outputs": [dataset(uri) for uri in outputs] if event_type == "COMPLETE" else []}
        print(json.dumps(event), flush=True)
        if endpoint:
            request = Request(endpoint.rstrip("/") + "/api/v1/lineage", json.dumps(event).encode(),
                              {"Content-Type": "application/json"})
            try:
                with urlopen(request, timeout=5):
                    pass
            except OSError as error:
                print(json.dumps({"event": "lineage_delivery_failed", "error": str(error)}), flush=True)
    emit("START")
    try:
        yield
    except Exception:
        emit("FAIL")
        raise
    else:
        emit("COMPLETE")
