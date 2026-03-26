import logging
import json
from datetime import datetime

logging.basicConfig(level=logging.INFO)

def log_event(job_id, event, extra=None):
    log = {
        "timestamp": datetime.utcnow().isoformat(),
        "job_id": job_id,
        "event": event
    }

    if extra:
        log.update(extra)

    logging.info(json.dumps(log))