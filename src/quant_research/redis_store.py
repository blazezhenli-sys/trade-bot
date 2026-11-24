"""Redis-backed snapshots for the live crypto dashboard."""

from __future__ import annotations

import json
import os
from typing import Any

from redis.asyncio import Redis


class RedisQuoteStore:
    """Store the latest normalized quote snapshot with a short safety TTL."""

    def __init__(self, url: str | None = None, *, key: str = "quant-research:quotes") -> None:
        self.url = url or os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
        self.key = key
        self.channel = f"{key}:updates"
        self.client: Redis = Redis.from_url(self.url, decode_responses=True)
        self.last_error: str | None = None

    async def ping(self) -> bool:
        try:
            await self.client.ping()
            self.last_error = None
            return True
        except Exception as exc:
            self.last_error = str(exc)
            return False

    async def write(self, payload: dict[str, Any], *, ttl_seconds: int = 120) -> bool:
        try:
            encoded = json.dumps(payload, separators=(",", ":"))
            await self.client.set(self.key, encoded, ex=ttl_seconds)
            await self.client.publish(self.channel, encoded)
            self.last_error = None
            return True
        except Exception as exc:
            self.last_error = str(exc)
            return False

    async def read(self) -> dict[str, Any] | None:
        try:
            encoded = await self.client.get(self.key)
            self.last_error = None
            return json.loads(encoded) if encoded else None
        except Exception as exc:
            self.last_error = str(exc)
            return None

    async def close(self) -> None:
        await self.client.aclose()
