from __future__ import annotations

import os

import uvloop

from txguard.services.feature_worker.worker import main

if __name__ == "__main__":
    os.environ.setdefault("TXG_SERVICE_NAME", "feature-worker")
    os.environ.setdefault("TXG_METRICS_PORT", "9102")
    uvloop.install()
    main()
