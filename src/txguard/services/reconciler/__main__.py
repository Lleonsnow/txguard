from __future__ import annotations

import os

import uvloop

from txguard.services.reconciler.worker import main

if __name__ == "__main__":
    os.environ.setdefault("TXG_SERVICE_NAME", "reconciler")
    os.environ.setdefault("TXG_METRICS_PORT", "9107")
    uvloop.install()
    main()
