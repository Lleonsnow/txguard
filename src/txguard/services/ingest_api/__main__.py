from __future__ import annotations

import os

import uvicorn
import uvloop


def main() -> None:
    uvloop.install()
    os.environ.setdefault("TXG_SERVICE_NAME", "ingest-api")
    uvicorn.run(
        "txguard.services.ingest_api.app:build_default_app",
        factory=True,
        host="0.0.0.0",
        port=8000,
        log_config=None,
        access_log=False,
    )


if __name__ == "__main__":
    main()
