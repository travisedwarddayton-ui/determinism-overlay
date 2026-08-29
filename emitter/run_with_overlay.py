"""Drive the determinism-overlay from a real LangGraph run.

Opt-in, fail-open: if the overlay service isn't reachable, the graph runs
exactly as it would otherwise. Wrap any LangGraph with `astream`:

    from run_with_overlay import run_with_overlay

    final = await run_with_overlay(
        graph, initial_state,
        # map your node names -> illustration phases:
        phase_of=lambda node, state: {
            "generate":  "sample",
            "validate":  "schema",
            "evaluate":  "eval",
            "refine":    "refine",
            "commit":    "commit",
        }.get(node, "sample"),
        # pull eval state -> readout fields (all optional):
        readout=lambda state: {
            "iter":   state.get("iteration", 1),
            "gates":  state.get("gates_passed", 0),
            "result": "fail" if state.get("gate_failed") else "pass",
            "caption": state.get("caption", ""),
            "temp":   state.get("temperature", 0.7),
        },
    )

The overlay snaps from AUTOPLAY to LIVE the moment beats arrive, and falls
back to autoplay after ~12 s of silence.
"""
from __future__ import annotations

import os
from typing import Any, Callable

try:
    import httpx
except Exception:  # fail-open: no httpx -> no overlay, graph still runs
    httpx = None

OVERLAY_URL = os.environ.get("OVERLAY_URL", "http://127.0.0.1:8010")
ENABLED = os.environ.get("OVERLAY", "1") != "0"


async def _post(client, payload: dict[str, Any]) -> None:
    try:
        await client.post(f"{OVERLAY_URL}/ingest", json=payload, timeout=0.6)
    except Exception:
        pass  # never let telemetry break the run


async def run_with_overlay(
    graph,
    state: dict[str, Any],
    *,
    phase_of: Callable[[str, dict], str],
    readout: Callable[[dict], dict] | None = None,
    name: str = "run",
):
    """astream `graph` over `state`, posting one beat per node step."""
    if not (ENABLED and httpx is not None):
        return await graph.ainvoke(state)

    async with httpx.AsyncClient() as client:
        await _post(client, {"type": "mode", "mode": "live", "name": name})
        last: dict[str, Any] = {}
        async for step in graph.astream(state):
            # langgraph stream yields {node_name: node_output}
            for node, out in step.items():
                merged = {**last, **(out or {})}
                last = merged
                info = (readout(merged) if readout else {}) or {}
                await _post(client, {
                    "type": "beat",
                    "phase": phase_of(node, merged),
                    "status": node,
                    "iter": info.get("iter", 1),
                    "gates": info.get("gates", 0),
                    "result": info.get("result", "pass"),
                    "temp": info.get("temp", 0.7),
                    "caption": info.get("caption", ""),
                })
        await _post(client, {"type": "beat", "phase": "commit", "status": "done",
                             "iter": last.get("iteration", 1), "gates": 3,
                             "result": "pass", "caption": "Run complete."})
        # hand the overlay back to its teaching loop
        await _post(client, {"type": "mode", "mode": "autoplay"})
        return last
