#!/usr/bin/env python3
"""
app.py — Web interface for the OpenAI Status Monitor

Runs the monitor in the background and exposes two endpoints:

  GET /         → HTML dashboard (live-updating via EventSource)
  GET /events   → SSE stream consumed by the dashboard (and any HTTP client)
  GET /health   → simple health check for load balancers / uptime monitors

The monitor itself is unchanged — app.py only adds a broadcast hook so
events are forwarded to SSE subscribers in addition to being printed to stdout.

Deploy anywhere that runs a Docker container and exposes a public URL
(Railway, Render, Fly.io, etc.).
"""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncGenerator

import aiohttp
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, StreamingResponse

from monitor import StatusPageMonitor, PAGES


# ---------------------------------------------------------------------------
# Event broadcaster
# ---------------------------------------------------------------------------
# Each SSE client gets its own asyncio.Queue.  When the monitor emits an
# event, it is pushed to every active queue simultaneously.

_subscribers: list[asyncio.Queue] = []


async def _broadcast(event: dict) -> None:
    """Push one event to every connected SSE client."""
    for q in list(_subscribers):
        await q.put(event)


# ---------------------------------------------------------------------------
# FastAPI lifespan — start/stop the monitor background task
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator:
    connector = aiohttp.TCPConnector(limit=500, ttl_dns_cache=300)
    headers = {"Accept": "application/json", "User-Agent": "StatusMonitor/1.0"}

    async with aiohttp.ClientSession(connector=connector, headers=headers) as session:
        monitors = [
            StatusPageMonitor(
                name=p["name"],
                base_url=p["url"],
                session=session,
                poll_interval=p.get("poll_interval", 30),
                on_event=_broadcast,
            )
            for p in PAGES
        ]
        tasks = [asyncio.create_task(m.run(), name=m.name) for m in monitors]
        yield
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------

app = FastAPI(title="OpenAI Status Monitor", lifespan=lifespan)


# ---------------------------------------------------------------------------
# SSE endpoint
# ---------------------------------------------------------------------------

@app.get("/events")
async def sse_stream():
    """
    Server-Sent Events stream.  Connect with:
        curl -N https://<host>/events
        new EventSource("https://<host>/events")   ← used by the dashboard
    """
    q: asyncio.Queue = asyncio.Queue()
    _subscribers.append(q)

    async def generator():
        try:
            # Send a heartbeat immediately so the client knows the connection is live.
            yield ": heartbeat\n\n"
            while True:
                try:
                    event = await asyncio.wait_for(q.get(), timeout=25)
                    yield f"data: {json.dumps(event)}\n\n"
                except asyncio.TimeoutError:
                    # SSE keepalive — prevents proxies from closing idle connections.
                    yield ": keepalive\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            _subscribers.remove(q)

    return StreamingResponse(
        generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",   # disable nginx buffering
        },
    )


# ---------------------------------------------------------------------------
# Health check
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    return {
        "status": "ok",
        "subscribers": len(_subscribers),
        "monitors": len(PAGES),
        "utc": datetime.now(timezone.utc).isoformat(),
    }


# ---------------------------------------------------------------------------
# HTML dashboard
# ---------------------------------------------------------------------------

_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>OpenAI Status Monitor</title>
  <style>
    *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }

    body {
      font-family: "SF Mono", "Fira Code", "Consolas", monospace;
      background: #0d1117;
      color: #c9d1d9;
      min-height: 100vh;
      display: flex;
      flex-direction: column;
    }

    header {
      padding: 1.25rem 2rem;
      background: #161b22;
      border-bottom: 1px solid #30363d;
      display: flex;
      align-items: center;
      gap: 1rem;
    }

    header h1 { font-size: 1.1rem; color: #f0f6fc; font-weight: 600; }

    #indicator {
      width: 10px; height: 10px; border-radius: 50%;
      background: #3fb950;
      box-shadow: 0 0 6px #3fb950;
      transition: background 0.3s;
      flex-shrink: 0;
    }
    #indicator.disconnected { background: #f85149; box-shadow: 0 0 6px #f85149; }

    #status-text { font-size: 0.75rem; color: #8b949e; margin-left: auto; }

    main { flex: 1; padding: 1.5rem 2rem; }

    #empty {
      text-align: center;
      color: #8b949e;
      margin-top: 4rem;
      font-size: 0.9rem;
      line-height: 1.8;
    }
    #empty span { font-size: 2rem; display: block; margin-bottom: 0.5rem; }

    #feed { display: flex; flex-direction: column; gap: 0.75rem; }

    .event-card {
      background: #161b22;
      border: 1px solid #30363d;
      border-radius: 6px;
      padding: 1rem 1.25rem;
      animation: slide-in 0.25s ease;
    }
    @keyframes slide-in {
      from { opacity: 0; transform: translateY(-8px); }
      to   { opacity: 1; transform: translateY(0); }
    }

    .event-card.new { border-color: #f85149; }
    .event-card.resolved { border-color: #3fb950; }
    .event-card.investigating, .event-card.monitoring { border-color: #d29922; }
    .event-card.degraded { border-color: #d29922; }

    .event-meta {
      font-size: 0.72rem;
      color: #8b949e;
      margin-bottom: 0.4rem;
    }

    .event-product {
      font-size: 0.95rem;
      color: #f0f6fc;
      font-weight: 600;
      margin-bottom: 0.25rem;
    }

    .event-status {
      font-size: 0.85rem;
      color: #79c0ff;
      margin-bottom: 0.2rem;
    }

    .event-message {
      font-size: 0.82rem;
      color: #c9d1d9;
      line-height: 1.5;
    }

    footer {
      padding: 0.75rem 2rem;
      background: #161b22;
      border-top: 1px solid #30363d;
      font-size: 0.72rem;
      color: #484f58;
    }
  </style>
</head>
<body>

<header>
  <div id="indicator"></div>
  <h1>OpenAI Status Monitor</h1>
  <span id="status-text">Connecting…</span>
</header>

<main>
  <div id="empty">
    <span>&#x1F7E2;</span>
    All systems operational — waiting for events&hellip;<br>
    New incidents, status transitions, and component changes will appear here.
  </div>
  <div id="feed" style="display:none;"></div>
</main>

<footer>
  Streaming via Server-Sent Events &mdash; poll interval: 30s &mdash;
  raw stream: <a href="/events" style="color:#58a6ff">/events</a> &nbsp;|&nbsp;
  health: <a href="/health" style="color:#58a6ff">/health</a>
</footer>

<script>
  const indicator   = document.getElementById('indicator');
  const statusText  = document.getElementById('status-text');
  const emptyMsg    = document.getElementById('empty');
  const feed        = document.getElementById('feed');
  let   eventCount  = 0;

  function cardClass(status) {
    const s = (status || '').toLowerCase();
    if (s.includes('new incident'))   return 'new';
    if (s.includes('resolved'))       return 'resolved';
    if (s.includes('investigating'))  return 'investigating';
    if (s.includes('monitoring'))     return 'monitoring';
    if (s.includes('degraded') || s.includes('outage')) return 'degraded';
    return '';
  }

  function addEvent(ev) {
    if (eventCount === 0) {
      emptyMsg.style.display = 'none';
      feed.style.display     = 'flex';
    }
    eventCount++;

    const card = document.createElement('div');
    card.className = 'event-card ' + cardClass(ev.status);

    card.innerHTML = `
      <div class="event-meta">[${ev.timestamp} UTC]</div>
      <div class="event-product">&#x1F4E1; ${ev.product}</div>
      <div class="event-status">${ev.status}</div>
      ${ev.message ? `<div class="event-message">${ev.message}</div>` : ''}
    `;
    feed.prepend(card);  // newest first
  }

  function connect() {
    const es = new EventSource('/events');

    es.onopen = () => {
      indicator.classList.remove('disconnected');
      statusText.textContent = 'Live — ' + new Date().toUTCString();
    };

    es.onmessage = (e) => {
      try { addEvent(JSON.parse(e.data)); } catch {}
    };

    es.onerror = () => {
      indicator.classList.add('disconnected');
      statusText.textContent = 'Reconnecting…';
      es.close();
      setTimeout(connect, 3000);  // auto-reconnect
    };
  }

  connect();
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return _HTML


# ---------------------------------------------------------------------------
# Entry point (uvicorn)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=8000, reload=False)
