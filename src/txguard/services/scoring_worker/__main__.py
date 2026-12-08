from __future__ import annotations

import os

import uvloop

from txguard.services.scoring_worker.worker import main

if __name__ == "__main__":
    os.environ.setdefault("TXG_SERVICE_NAME", "scoring-worker")
    os.environ.setdefault("TXG_METRICS_PORT", "9103")
    uvloop.install()
    main()
