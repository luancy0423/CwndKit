"""Conservative HTTP classification and incremental SSE framing."""

import codecs
import json
import math
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime


def retry_after(value: str | None, milliseconds: str | None = None) -> float:
    delays = [0.0]
    for raw, scale in ((value, 1.0), (milliseconds, 0.001)):
        if raw is None:
            continue
        try:
            seconds = float(raw) * scale
        except ValueError:
            if scale != 1.0:
                continue
            try:
                date = parsedate_to_datetime(raw)
                # HTTP-date is an absolute UTC instant. Convert once at receipt.
                seconds = (
                    date.replace(tzinfo=date.tzinfo or timezone.utc)
                    - datetime.now(timezone.utc)
                ).total_seconds()
            except (TypeError, ValueError, OverflowError):
                continue
        if math.isfinite(seconds):
            delays.append(seconds)
    return max(delays)


class Adapter:
    def classify(self, status: int, body: bytes) -> tuple[str, str]:
        try:
            err = json.loads(body)["error"]
            codes = {str(err.get(key)).lower() for key in ("code", "type")}
        except (KeyError, ValueError, TypeError, AttributeError):
            codes = set()
        if (
            codes
            & {
                "insufficient_quota",
                "billing_hard_limit_reached",
                "credit_balance_exhausted",
                "enforced_spend_limit_reached",
            }
            or status == 402
        ):
            return "quota_blocked", "billing limit"
        if status in (401, 403):
            return "credential_blocked", "authorization status"
        if status == 429:
            if codes & {"concurrency_limit", "too_many_concurrent_requests"}:
                return "concurrency", "provider concurrency code"
            if codes & {"rpm", "tpm", "rate_limit_exceeded"}:
                return "rate", "provider rate code"
            return "rate", "ambiguous 429"
        return (
            ("server", "server status")
            if status >= 500
            else ("parameter", "HTTP rejection")
        )

    def has_content(self, obj) -> bool:
        if isinstance(obj, dict) and isinstance(obj.get("choices"), list):
            for choice in obj["choices"]:
                if isinstance(choice, dict):
                    delta = choice.get("delta")
                    if (
                        choice.get("text")
                        or isinstance(delta, dict)
                        and any(
                            delta.get(k)
                            for k in (
                                "content",
                                "tool_calls",
                                "function_call",
                                "reasoning_content",
                            )
                        )
                    ):
                        return True
            return False
        return not (isinstance(obj, dict) and set(obj) == {"usage"})

    def complete(self, data: str) -> bool:
        return data == "[DONE]"


async def events(chunks, limit: int):
    decoder = codecs.getincrementaldecoder("utf8")()
    data: list[str] = []
    line, kind, size, cr = "", "message", 0, False
    async for chunk in chunks:
        for char in decoder.decode(chunk):
            if cr and char == "\n":
                cr = False
                continue
            cr = char == "\r"
            if char not in "\r\n":
                line += char
                size += len(char.encode())
                if size > limit:
                    raise ValueError("event size")
                continue
            if not line:
                if data:
                    yield kind, "\n".join(data)
                data, kind, size = [], "message", 0
            else:
                key, _, value = line.partition(":")
                value = value.removeprefix(" ")
                if key == "data":
                    data.append(value)
                elif key == "event":
                    kind = value
                elif line.startswith(":"):
                    size -= len(line.encode())
            line = ""
    decoder.decode(b"", final=True)
