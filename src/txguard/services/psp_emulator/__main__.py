from __future__ import annotations

import os

import uvicorn
import uvloop


def main() -> None:
    uvloop.install()
    os.environ.setdefault("TXG_SERVICE_NAME", "psp-emulator")
    uvicorn.run(
        "txguard.services.psp_emulator.app:build_default_app",
        factory=True,
        host="0.0.0.0",
        port=8003,
        log_config=None,
        access_log=False,
    )


if __name__ == "__main__":
    main()
