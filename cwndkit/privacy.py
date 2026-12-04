"""Sanitize opt-in retained JSON. The live caller owns its original data."""

import logging
import re
from contextvars import ContextVar

# HTTPX logs the full URL at INFO when applications enable root logging.
# Suppress that transport log only within CwndKit's own send operation.
managed_send = ContextVar("cwndkit_managed_send", default=False)


def _outside_managed_send(record: logging.LogRecord) -> bool:
    return not managed_send.get()


logging.getLogger("httpx").addFilter(_outside_managed_send)

SENSITIVE = re.compile(
    r"(?:proxy[-_])?authorization|cookie|set-cookie|(?:x[-_])?api[-_]?key|(?:access[-_]|refresh[-_]|id[-_])?token|(?:client[-_])?secret|password|signature|credential",
    re.I,
)
URL_VALUE = re.compile(r"([?&][^\s&=#]+)=([^\s&#]+)")
BEARER = re.compile(r"\bBearer\s+[A-Za-z0-9._~+/=:-]+", re.I)


def scrub(data, credential=None):
    if isinstance(data, dict):
        return {
            k: ("[redacted]" if SENSITIVE.fullmatch(str(k)) else scrub(v, credential))
            for k, v in data.items()
        }
    if isinstance(data, list):
        return [scrub(v, credential) for v in data]
    if isinstance(data, str):
        if credential:
            data = data.replace(credential, "[redacted]")
        data = re.sub(
            r"(?im)\b((?:proxy-)?authorization|(?:x-)?api[-_]key)\s*[:=]\s*[^\r\n]+",
            r"\1: [redacted]",
            data,
        )
        return URL_VALUE.sub(r"\1=[redacted]", BEARER.sub("Bearer [redacted]", data))
    return data
