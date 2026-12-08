from __future__ import annotations

import os

import uvloop

from txguard.services.payments_service.worker import main

if __name__ == "__main__":
    os.environ.setdefault("TXG_SERVICE_NAME", "payments-service")
    os.environ.setdefault("TXG_METRICS_PORT", "9106")
    uvloop.install()
    main()
