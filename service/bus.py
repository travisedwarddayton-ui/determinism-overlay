"""In-process async pub/sub fan-out for SSE clients.

The /ingest endpoint publish()es events from a live LangGraph run; every
connected /events client gets its own queue and receives them. Mirrors the
SSE-not-WebSocket convention used across /mnt/projects/dev (and stage-deck).
"""
from __future__ import annotations

import asyncio
import json
from typing import Any


class EventBus:
    def __init__(self) -> None:
        self._subscribers: set[asyncio.Queue] = set()
        # last-known event per "channel" so a freshly connected overlay can paint
        # its current state immediately instead of waiting for the next event.
        self._latest: dict[str, dict[str, Any]] = {}

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=256)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        self._subscribers.discard(q)

    def snapshot(self) -> list[dict[str, Any]]:
        """Replay the latest event of each retained channel to a new subscriber."""
        return list(self._latest.values())

    def publish(self, event: dict[str, Any]) -> None:
        channel = event.get("type", "?")
        # "mode" is sticky (autoplay vs live); beat/node events are a stream.
        if channel in ("mode",):
            self._latest[channel] = event
        for q in list(self._subscribers):
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                # slow client: drop oldest, keep newest
                try:
                    q.get_nowait()
                    q.put_nowait(event)
                except Exception:
                    pass

    @staticmethod
    def sse(event: dict[str, Any]) -> str:
        return f"data: {json.dumps(event, default=str)}\n\n"


bus = EventBus()
