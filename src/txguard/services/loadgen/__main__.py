from __future__ import annotations

import os
from pathlib import Path


def _prepare_env() -> None:
    os.environ.setdefault("TXG_SERVICE_NAME", "loadgen")
    os.environ.setdefault("TXG_LOADGEN_HTTP_PORT", "8002")
    prom = Path(os.environ.get("PROMETHEUS_MULTIPROC_DIR", "/tmp/txg_prom"))
    prom.mkdir(parents=True, exist_ok=True)
    os.environ["PROMETHEUS_MULTIPROC_DIR"] = str(prom)


if __name__ == "__main__":
    _prepare_env()
    import uvloop

    from txguard.services.loadgen.app import main

    uvloop.install()
    main()
