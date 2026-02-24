#!/usr/bin/env python3
"""
OpenAI Status Monitor
=====================
Tracks and logs service incidents from https://status.openai.com.

Design
------
* Async-first: each status page runs as a lightweight asyncio coroutine.
  A single event loop + one shared aiohttp session handles 100+ pages with
  no extra threads or processes.

* Event-driven detection: on every poll cycle we diff against the last known
  state. Only when something genuinely changes (new incident, status transition,
  component degradation) do we emit an event.  Everything else is silently
  discarded, keeping output actionable.

* Content fingerprinting: the API omits ETags, so we compare the page-level
  `updated_at` timestamp as a cheap "has anything changed?" gate before
  doing any JSON diffing.

* Jitter: each coroutine adds a small random offset to its sleep so that
  100 concurrent monitors don't all hammer the network at the same second.

Scalability
-----------
To monitor additional providers (GitHub, Stripe, Anthropic, …), add an entry
to the PAGES list at the bottom of this file.  Each entry costs one extra
coroutine — no infrastructure changes required.
"""

from __future__ import annotations

import asyncio
import logging
import random
from datetime import datetime, timezone
from typing import Optional

import aiohttp

# ---------------------------------------------------------------------------
# Logging — quiet by default; set to DEBUG for verbose HTTP tracing.
# ---------------------------------------------------------------------------
logging.basicConfig(level=logging.WARNING, format="%(levelname)s: %(message)s")
log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _fmt_ts(iso: str) -> str:
    """Convert an ISO-8601 string to a human-readable UTC timestamp."""
    if not iso:
        return _now()
    try:
        dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        return iso


def _separator() -> None:
    print("-" * 72)


# ---------------------------------------------------------------------------
# Core monitor
# ---------------------------------------------------------------------------

class StatusPageMonitor:
    """
    Monitors one Statuspage-compatible JSON API for:
      • New incidents
      • Incident status transitions  (investigating → monitoring → resolved)
      • Per-component status changes (operational → degraded → outage)

    Compatible with both Atlassian Statuspage and incident.io hosted pages.
    """

    _INCIDENTS = "/api/v2/incidents.json"
    _SUMMARY   = "/api/v2/summary.json"

    def __init__(
        self,
        name: str,
        base_url: str,
        session: aiohttp.ClientSession,
        poll_interval: int = 30,
        on_event=None,          # optional async callable(event: dict)
    ) -> None:
        self.name           = name
        self.base_url       = base_url.rstrip("/")
        self.session        = session
        self.poll_interval  = poll_interval
        self._on_event      = on_event  # hook for the web layer

        # Incident state
        self._seen_incidents: set[str]         = set()   # known incident IDs
        self._incident_status: dict[str, str]  = {}      # id → status
        self._seen_updates: set[str]           = set()   # known update IDs

        # Component state
        self._component_status: dict[str, str] = {}      # id → status

        # Content fingerprints (page.updated_at from each endpoint)
        self._incidents_ts: str = ""
        self._summary_ts:   str = ""

        self._initialized = False

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    async def _fetch(self, path: str) -> Optional[dict]:
        url = self.base_url + path
        try:
            async with self.session.get(
                url, timeout=aiohttp.ClientTimeout(total=15)
            ) as resp:
                resp.raise_for_status()
                return await resp.json(content_type=None)
        except asyncio.TimeoutError:
            log.warning("[%s] Timeout: %s", self.name, path)
        except aiohttp.ClientResponseError as exc:
            log.warning("[%s] HTTP %s: %s", self.name, exc.status, path)
        except aiohttp.ClientError as exc:
            log.warning("[%s] Connection error: %s", self.name, exc)
        return None

    # ------------------------------------------------------------------
    # Emitter
    # ------------------------------------------------------------------

    def _emit(self, product: str, status: str, message: str, ts: str = "") -> None:
        timestamp = ts or _now()
        print(f"\n[{timestamp}] Product: {product}")
        print(f"Status: {status}")
        if message:
            print(f"Details: {message}")
        _separator()

        if self._on_event:
            event = {"timestamp": timestamp, "product": product, "status": status, "message": message}
            asyncio.get_event_loop().create_task(self._on_event(event))

    # ------------------------------------------------------------------
    # Incident processing
    # ------------------------------------------------------------------

    def _process_incidents(self, data: dict) -> None:
        page_ts = data.get("page", {}).get("updated_at", "")

        # Content fingerprint gate — skip full diffing if nothing changed.
        if self._initialized and page_ts and page_ts == self._incidents_ts:
            return
        self._incidents_ts = page_ts

        for inc in data.get("incidents", []):
            inc_id     = inc.get("id", "")
            inc_name   = inc.get("name", "Unknown incident")
            inc_status = inc.get("status", "unknown")
            inc_impact = inc.get("impact", "")
            created_at = inc.get("created_at", "")
            updated_at = inc.get("updated_at", "")

            is_new        = inc_id not in self._seen_incidents
            status_changed = self._incident_status.get(inc_id) != inc_status

            self._seen_incidents.add(inc_id)
            self._incident_status[inc_id] = inc_status

            if self._initialized:
                if is_new:
                    impact_tag = f" [{inc_impact.upper()}]" if inc_impact else ""
                    self._emit(
                        product=self.name,
                        status=f"New Incident{impact_tag}: {inc_status.replace('_', ' ').title()}",
                        message=inc_name,
                        ts=_fmt_ts(created_at),
                    )
                elif status_changed:
                    self._emit(
                        product=self.name,
                        status=inc_status.replace("_", " ").title(),
                        message=inc_name,
                        ts=_fmt_ts(updated_at),
                    )

            # Track individual incident updates so we catch late-added detail.
            for upd in inc.get("incident_updates", []):
                upd_id     = upd.get("id", "")
                upd_body   = upd.get("body", "").strip()
                upd_status = upd.get("status", "")
                upd_ts     = upd.get("created_at", "")

                if not upd_id or upd_id in self._seen_updates:
                    continue
                self._seen_updates.add(upd_id)

                # Only surface updates that carry a user-visible message.
                if self._initialized and upd_body:
                    self._emit(
                        product=self.name,
                        status=upd_status.replace("_", " ").title(),
                        message=upd_body,
                        ts=_fmt_ts(upd_ts),
                    )

    # ------------------------------------------------------------------
    # Component (summary) processing
    # ------------------------------------------------------------------

    def _process_summary(self, data: dict) -> None:
        page_ts = data.get("page", {}).get("updated_at", "")

        if self._initialized and page_ts and page_ts == self._summary_ts:
            return
        self._summary_ts = page_ts

        for comp in data.get("components", []):
            comp_id     = comp.get("id", "")
            comp_name   = comp.get("name", "Unknown component")
            comp_status = comp.get("status", "operational")
            updated_at  = comp.get("updated_at", "")

            if not comp_id:
                continue

            prev = self._component_status.get(comp_id)
            self._component_status[comp_id] = comp_status

            if not self._initialized or prev is None or prev == comp_status:
                continue

            # Emit on any non-trivial status transition.
            self._emit(
                product=f"{self.name} — {comp_name}",
                status=comp_status.replace("_", " ").title(),
                message=(
                    f"Component status changed: "
                    f"'{prev.replace('_', ' ')}' → '{comp_status.replace('_', ' ')}'"
                ),
                ts=_fmt_ts(updated_at),
            )

    # ------------------------------------------------------------------
    # Run loop
    # ------------------------------------------------------------------

    async def run(self) -> None:
        """Poll indefinitely. Cancellation-safe."""
        print(f"  • {self.name:<28}  {self.base_url}")

        # ── Seed: load current state without emitting historical events ──
        inc_data = await self._fetch(self._INCIDENTS)
        sum_data = await self._fetch(self._SUMMARY)

        if inc_data:
            self._process_incidents(inc_data)
        if sum_data:
            self._process_summary(sum_data)

        self._initialized = True

        print(
            f"    Seeded {len(self._seen_incidents)} incident(s), "
            f"{len(self._component_status)} component(s). "
            f"Watching for changes every {self.poll_interval}s …"
        )

        # ── Poll loop ──────────────────────────────────────────────────
        while True:
            # Jitter prevents all coroutines from firing simultaneously
            # when many monitors share the same poll_interval.
            jitter = random.uniform(0.0, min(5.0, self.poll_interval * 0.1))
            await asyncio.sleep(self.poll_interval + jitter)

            try:
                inc_data = await self._fetch(self._INCIDENTS)
                sum_data = await self._fetch(self._SUMMARY)

                if inc_data:
                    self._process_incidents(inc_data)
                if sum_data:
                    self._process_summary(sum_data)

            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                log.warning("[%s] Unexpected error: %s", self.name, exc)


# ---------------------------------------------------------------------------
# Manager: runs N monitors concurrently in a single event loop
# ---------------------------------------------------------------------------

async def run_monitors(pages: list[dict]) -> None:
    """
    Launch one coroutine per status page, all sharing one aiohttp session.

    Resource profile (per added page): ~2 KB state + 2 coroutine frames.
    No threads, no processes — pure async I/O.
    """
    started = _now()
    print("=" * 72)
    print(f"  OpenAI Status Monitor  |  {started} UTC")
    print("=" * 72)
    print(f"\nMonitoring {len(pages)} page(s):")

    connector = aiohttp.TCPConnector(
        limit=500,           # total open connections across all monitors
        ttl_dns_cache=300,   # cache DNS for 5 min to reduce resolver load
    )
    headers = {
        "Accept":     "application/json",
        "User-Agent": "StatusMonitor/1.0",
    }

    async with aiohttp.ClientSession(connector=connector, headers=headers) as session:
        monitors = [
            StatusPageMonitor(
                name=p["name"],
                base_url=p["url"],
                session=session,
                poll_interval=p.get("poll_interval", 30),
            )
            for p in pages
        ]
        tasks = [asyncio.create_task(m.run(), name=m.name) for m in monitors]
        print()

        try:
            await asyncio.gather(*tasks)
        except (asyncio.CancelledError, Exception):
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
# Add any Statuspage-compatible status page here.
# Each entry is one extra coroutine — no infrastructure changes needed.
# ---------------------------------------------------------------------------

PAGES: list[dict] = [
    {
        "name":          "OpenAI",
        "url":           "https://status.openai.com",
        "poll_interval": 30,   # seconds
    },
    # ── Uncomment to monitor additional providers ────────────────────────
    # {"name": "Anthropic",  "url": "https://www.anthropicstatus.com",  "poll_interval": 60},
    # {"name": "GitHub",     "url": "https://www.githubstatus.com",     "poll_interval": 60},
    # {"name": "Cloudflare", "url": "https://www.cloudflarestatus.com", "poll_interval": 60},
    # {"name": "Stripe",     "url": "https://status.stripe.com",        "poll_interval": 60},
    # {"name": "Twilio",     "url": "https://status.twilio.com",        "poll_interval": 60},
]


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    try:
        asyncio.run(run_monitors(PAGES))
    except KeyboardInterrupt:
        print(f"\n[{_now()}] Stopped.")


if __name__ == "__main__":
    main()
