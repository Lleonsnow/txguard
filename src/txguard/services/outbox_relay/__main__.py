from __future__ import annotations

import os

import uvloop

from txguard.services.outbox_relay.relay import main

if __name__ == "__main__":
    os.environ.setdefault("TXG_SERVICE_NAME", "outbox-relay")
    os.environ.setdefault("TXG_METRICS_PORT", "9101")
    uvloop.install()
    main()
