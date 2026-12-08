from __future__ import annotations

import os

import uvloop

os.environ.setdefault("TXG_SERVICE_NAME", "ws-gateway")
os.environ.setdefault("TXG_METRICS_PORT", "8001")

from txguard.services.ws_gateway.app import main

if __name__ == "__main__":
    uvloop.install()
    main()
