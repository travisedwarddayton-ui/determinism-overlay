# determinism-overlay

A live web/SSE **illustration** of the one idea behind every LangGraph pipeline
here: an LLM is a *stochastic function* — same prompt, different draws — and
LangGraph is the *deterministic harness* wrapped around it. Built in the same
glass command-center language as `stage-deck`, for talks and the OBS virtual cam.

## The message it makes

```
            ┌──────────── LANGGRAPH · DETERMINISTIC HARNESS ─────────────┐
            │                                                            │
 PROMPT ──► │   ( LLM CORE )  ──►  SCHEMA   ──►  EVALUATOR GATES  ──┐    │ ──►  OUTPUT
            │    stochastic        contract       grounded/faithful │    │      validated
            │    temp > 0          valid parse     score ≥ τ        │    │      reproducible
            │        ▲                                              │    │
            │        └────────  REFINE · bounded retries  ◄─────────┘    │
            └────────────────────────────────────────────────────────────┘
```

- **The core stays probabilistic.** The noisy blob *samples* — every draw differs.
- **The harness is fixed.** Schema contract + evaluator gates accept a draw only
  when it passes; a failing gate routes back through a **bounded refine loop**.
- **Determinism is the system property, not the core's.** The output leaves the
  harness only after it converges — validated, grounded, reproducible.

The autoplay loop tells the full story (sample → schema → gate fails →
refine → re-sample → all gates pass → commit) in ~22 s, then repeats.

## Run

    uv venv && uv pip install -e .          # fastapi uvicorn
    .venv/bin/python -m uvicorn service.app:app --host 127.0.0.1 --port 8010

Open <http://localhost:8010/>. Point an OBS Browser Source at the same URL
(2560×1440 canvas; scales to any size). No-cache headers are set so CEF reloads.

## Drive it with a real run (optional)

The overlay snaps from **AUTOPLAY** to **LIVE** when a LangGraph run posts beats:

    from emitter.run_with_overlay import run_with_overlay
    final = await run_with_overlay(graph, state, phase_of=..., readout=...)

See `emitter/run_with_overlay.py` for the node→phase mapping. It's opt-in and
fail-open — if the service is down, the graph runs untouched. After the run it
hands the overlay back to its teaching loop.

## Endpoints

- `GET /` — the overlay
- `GET /events` — SSE stream of beats
- `POST /ingest` — `{type:"beat", phase, iter, gates, result, caption, temp}`
- `GET /health`
