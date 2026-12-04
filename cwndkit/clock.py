"""A ledger-local monotonic timeline shared by the broker and its status reader."""

import ctypes
import json
import sys
import time
import uuid
from pathlib import Path


def _boot_id() -> str:
    if sys.platform == "win32":
        # SystemBootEnvironmentInformation begins with the boot identifier GUID.
        buf = ctypes.create_string_buffer(64)
        if ctypes.windll.ntdll.NtQuerySystemInformation(90, buf, len(buf), None) == 0:
            return buf.raw[:16].hex()
    elif sys.platform.startswith("linux"):
        try:
            return Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        except OSError:
            pass
    return uuid.uuid4().hex


BOOT = _boot_id()


class LedgerClock:
    def __init__(self, db, *, writer):
        tick = time.monotonic()
        row = db.execute("select v from meta where k='clock'").fetchone()
        if row:
            boot, origin, base = json.loads(row[0])
        else:
            boot, origin, base = "", tick, time.time()
        if boot != BOOT:
            # On reboot (or migration), resume from the last durable observation.
            # Downtime cannot safely be inferred from a possibly adjusted wall clock.
            last = db.execute("""select max(t) from (
              select cast(v as real) t from meta where k='heartbeat'
              union all select max(ended) from attempts
              union all select max(started) from attempts)""").fetchone()[0]
            origin, base = tick, max(base, last or base) if row else (last or base)
        self.origin, self.base = origin, base
        if writer:
            with db:
                db.execute(
                    "insert or replace into meta values('clock',?)",
                    (json.dumps([BOOT, origin, base]),),
                )

    def now(self) -> float:
        return self.base + (time.monotonic() - self.origin)
