from __future__ import annotations

import os
import time
from uuid import UUID


def new_uuid7() -> UUID:
    """RFC 9562 UUIDv7 (unix-ts-ms + random)."""
    ts_ms = int(time.time() * 1000) & 0xFFFFFFFFFFFF
    rand = int.from_bytes(os.urandom(10), "big")
    value = (ts_ms << 80) | rand
    value = (value & ~(0xF << 76)) | (0x7 << 76)
    value = (value & ~(0x3 << 62)) | (0x2 << 62)
    return UUID(int=value)
