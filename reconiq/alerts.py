"""Send minimal failure metadata only to an operator-configured HTTPS receiver."""
import json
import logging
import os
from urllib.request import urlopen, Request
from urllib.parse import urlsplit


def notify(batch, task):
    endpoint=os.getenv('RECON_FAILURE_WEBHOOK')
    if not endpoint:
        return False
    try:
        if urlsplit(endpoint).scheme!='https':
            raise ValueError('HTTPS required')
        payload=json.dumps({'service':'ReconIQ','severity':'ERROR','batch':batch,'task':task}).encode()
        with urlopen(Request(endpoint,data=payload,headers={'Content-Type':'application/json'}),timeout=5) as response:
            return 200 <= response.status < 300
    except Exception:
        logging.warning('Failure notification unavailable. See local alerts.')
        return False
