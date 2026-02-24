# OpenAI Status Monitor

Tracks service incidents from [status.openai.com](https://status.openai.com) in real time and streams them to a live web dashboard.

## Endpoints

| Path | Description |
|---|---|
| `GET /` | Live HTML dashboard — events appear as they happen |
| `GET /events` | Raw SSE stream — pipe to `curl` or any EventSource client |
| `GET /health` | JSON health check for uptime monitors |

## Example output

```
[2026-02-23 15:33:28] Product: OpenAI
Status: New Incident [MINOR]: Investigating
Details: Elevated Error Rate for ChatGPT Conversations for Business and Enterprise Customers
------------------------------------------------------------------------
```

---

## Quickstart (local)

```bash
pip install -r requirements.txt
python app.py          # starts on http://localhost:8000
```

Open `http://localhost:8000` in a browser — the dashboard streams events live.

To consume the raw SSE stream directly:

```bash
curl -N http://localhost:8000/events
```

**Console-only** (no web server):

```bash
python monitor.py
```

---

## Deploy to Railway (recommended)

Railway auto-detects the `Dockerfile`, deploys it, and gives you a public HTTPS URL.

```bash
# 1. Install the Railway CLI
npm install -g @railway/cli

# 2. Login and create a new project
railway login
railway init

# 3. Deploy
railway up
```

Railway will print a URL like `https://openai-status-monitor-production.up.railway.app`.
That is the hosted link to share.

---

## Deploy to Render (alternative)

1. Push this folder to a GitHub repo
2. Go to [render.com](https://render.com) → New → **Web Service**
3. Connect the repo, select **Docker** as the environment
4. Set the port to `8000`
5. Click **Deploy**

Render provides a public `https://<service>.onrender.com` URL.

---

## Deploy with Docker (any VPS)

```bash
docker build -t status-monitor .
docker run -d -p 8000:8000 --name status-monitor status-monitor
```

---

## Design

| Concern | Approach |
|---|---|
| Event detection | Async polling every 30 s; diffs against last known state |
| Efficiency | `page.updated_at` fingerprint skips diffing when nothing changed |
| Scalability | 100+ pages = 100 coroutines; one event loop, one HTTP session |
| No duplicates | Incident/update IDs tracked in sets; each event emitted exactly once |
| Startup noise | Existing incidents are seeded silently; only new events are streamed |
| Web broadcast | SSE — each subscriber gets its own `asyncio.Queue`; monitor pushes to all |
| Reconnection | Browser EventSource auto-reconnects if the stream drops |

## Add more providers

Edit `PAGES` in `monitor.py`:

```python
PAGES = [
    {"name": "OpenAI",     "url": "https://status.openai.com",          "poll_interval": 30},
    {"name": "Anthropic",  "url": "https://www.anthropicstatus.com",    "poll_interval": 60},
    {"name": "GitHub",     "url": "https://www.githubstatus.com",       "poll_interval": 60},
    {"name": "Cloudflare", "url": "https://www.cloudflarestatus.com",   "poll_interval": 60},
]
```

Each entry is one extra coroutine — no other changes needed.
