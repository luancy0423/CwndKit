"""Sanitize opt-in retained JSON. The live caller owns its original data."""

import re

SENSITIVE = re.compile(
    r"authorization|(?:x[-_])?api[-_]?key|(?:access[-_]|refresh[-_]|id[-_])?token|(?:client[-_])?secret|password|signature|credential",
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
        return URL_VALUE.sub(r"\1=[redacted]", BEARER.sub("Bearer [redacted]", data))
    return data
