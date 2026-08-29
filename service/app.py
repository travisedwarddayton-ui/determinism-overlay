"""determinism-overlay — FastAPI + SSE service for the live illustration.

The overlay (web/) runs a self-contained autoplay loop that *teaches* the
mechanism by which LangGraph turns a stochastic LLM into a deterministic
system. When a real LangGraph run posts beats to /ingest, the overlay snaps
out of autoplay and mirrors the live run instead.

Endpoints:
  GET  /health    liveness
  GET  /events    SSE stream (beat events from a live run)
  POST /ingest    a run posts {type: "beat", phase, iter, gates, caption, ...}
  GET  /          static overlay (web/)

Run: uvicorn service.app:app --host 127.0.0.1 --port 8010
"""
from __future__ import annotations

import asyncio
import os
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from .bus import bus

WEB_DIR = Path(__file__).resolve().parent.parent / "web"

app = FastAPI(title="determinism-overlay")


@app.middleware("http")
async def no_cache(request: Request, call_next):
    resp = await call_next(request)
    # OBS's CEF aggressively caches; force fresh overlay assets every load.
    resp.headers["Cache-Control"] = "no-store, max-age=0"
    return resp


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/ingest")
async def ingest(request: Request):
    event = await request.json()
    if isinstance(event, dict) and "type" in event:
        bus.publish(event)
        return {"ok": True}
    return JSONResponse({"ok": False, "error": "need {type: ...}"}, status_code=400)


@app.get("/events")
async def events(request: Request):
    q = bus.subscribe()

    async def gen():
        # replay sticky state (e.g. current mode) so a fresh overlay paints instantly
        for ev in bus.snapshot():
            yield bus.sse(ev)
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    ev = await asyncio.wait_for(q.get(), timeout=15)
                    yield bus.sse(ev)
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            bus.unsubscribe(q)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# static overlay mounted last so it doesn't shadow the API routes
if WEB_DIR.is_dir():
    app.mount("/", StaticFiles(directory=str(WEB_DIR), html=True), name="web")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host="127.0.0.1",
        port=int(os.environ.get("OVERLAY_PORT", "8010")),
        log_level="info",
    )
