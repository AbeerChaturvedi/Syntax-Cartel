"""Track producer timestamps and retain independent per-source snapshots.

The global boundary is inclusive. An on-time observation must also move
its own source forward to advance its snapshot. First timestamp wins on
ties. Some producers timestamp assembled batches, not individual trades.
State is local to this event loop and resets on restart.
"""
import time
from collections import deque
from copy import deepcopy
from dataclasses import dataclass, field


@dataclass
class _SourceState:
    last_event_ms: int = 0
    last_seen_wall: float = field(default_factory=time.time)
    lkg_tick: dict | None = None  # last-known-good payload
    count: int = 0
    late_count: int = 0
    degraded: bool = False


class EventTimeWatermark:
    """Watermark tracker + LKG patcher for multi-source streams.

    Usage in the ingestion loop:

        wm = EventTimeWatermark(lateness_ms=300)
        wm.register_source("equities", stale_after_ms=2000)
        wm.register_source("macro_fred", stale_after_ms=900_000)

        # on each incoming tick:
        tick = wm.ingest(source="equities", tick_data=payload)
        # tick now carries:
        #   tick["watermark_ms"]         -> global watermark timestamp
        #   tick["is_degraded"]          -> True if any source is stale
        #   tick["degraded_sources"]     -> list of stale source names
    """

    def __init__(self, lateness_ms: int = 300):
        if type(lateness_ms) is not int or lateness_ms < 0:
            raise ValueError("Expected nonnegative integer lateness")
        self.lateness_ms = lateness_ms
        self._sources: dict[str, _SourceState] = {}
        self._source_staleness_ms: dict[str, int] = {}
        self._max_event_ms: int = 0
        # Rolling window of observed lateness for observability
        self._lateness_samples: deque = deque(maxlen=500)

    def register_source(self, name: str, stale_after_ms: int = 5000):
        """Declare a source and how long is 'too long' between ticks."""
        self._sources.setdefault(name, _SourceState())
        self._source_staleness_ms[name] = int(stale_after_ms)

    # ── core ingest ─────────────────────────────────────────────────
    def ingest(self, source: str, tick_data: dict) -> dict:
        """Tag a tick with event-time watermark metadata.

        Mutates and returns `tick_data`.  If the source is previously
        unknown, it's auto-registered with a 10-second staleness bound.
        """
        event_ms = tick_data.get("epoch_ms")
        if type(event_ms) is not int or event_ms < 0:
            raise ValueError("epoch_ms must be a nonnegative integer")
        if source not in self._sources:
            self.register_source(source, stale_after_ms=10_000)

        state = self._sources[source]
        late = event_ms < self._max_event_ms - self.lateness_ms
        advances = not late and (state.lkg_tick is None or event_ms > state.last_event_ms)
        tick_data["is_late"] = late
        tick_data["advances_source"] = advances
        if late:
            state.late_count += 1
        if advances:
            state.last_event_ms = event_ms
            state.last_seen_wall = time.time()

        state.count += 1
        self._max_event_ms = max(self._max_event_ms, event_ms)

        # Observability
        wall_ms = int(time.time() * 1000)
        self._lateness_samples.append(max(0, wall_ms - event_ms))

        # Compute global watermark + degraded-source list
        watermark_ms = max(0, self._max_event_ms - self.lateness_ms)
        degraded = self._check_staleness()

        tick_data["watermark_ms"] = int(watermark_ms)
        tick_data["is_degraded"] = bool(degraded)
        tick_data["degraded_sources"] = degraded
        if advances:
            state.lkg_tick = deepcopy(tick_data)
        return tick_data

    # ── LKG patching ────────────────────────────────────────────────
    def patch_with_lkg(self, sources: list[str]) -> dict[str, dict | None]:
        """Return LKG ticks for the listed sources (used when a window
        is ready to emit but a source has gone silent)."""
        return {s: deepcopy(self._sources[s].lkg_tick) if s in self._sources else None for s in sources}

    # ── observability ───────────────────────────────────────────────
    def status(self) -> dict:
        now_wall = time.time()
        now_ms = int(now_wall * 1000)
        sources = {}
        for name, st in self._sources.items():
            stale_ms = self._source_staleness_ms.get(name, 10_000)
            age_wall_ms = int((now_wall - st.last_seen_wall) * 1000)
            sources[name] = {
                "ticks": st.count,
                "late_ticks": st.late_count,
                "age_ms": age_wall_ms,
                "stale_after_ms": stale_ms,
                "degraded": age_wall_ms > stale_ms,
                "last_event_ms": st.last_event_ms,
            }
        samples = list(self._lateness_samples)
        return {
            "watermark_ms": max(0, self._max_event_ms - self.lateness_ms),
            "max_event_ms": self._max_event_ms,
            "wall_ms": now_ms,
            "lateness_ms_bound": self.lateness_ms,
            "lateness_p50": int(_percentile(samples, 0.50)) if samples else 0,
            "lateness_p95": int(_percentile(samples, 0.95)) if samples else 0,
            "lateness_p99": int(_percentile(samples, 0.99)) if samples else 0,
            "sources": sources,
        }

    # ── internals ───────────────────────────────────────────────────
    def _check_staleness(self) -> list[str]:
        now = time.time()
        stale: list[str] = []
        for name, st in self._sources.items():
            if st.count == 0:
                continue
            bound_ms = self._source_staleness_ms.get(name, 10_000)
            age_ms = (now - st.last_seen_wall) * 1000
            if age_ms > bound_ms:
                st.degraded = True
                stale.append(name)
            else:
                st.degraded = False
        return stale


def _percentile(data: list[float], q: float) -> float:
    if not data:
        return 0.0
    s = sorted(data)
    idx = int(q * (len(s) - 1))
    return float(s[idx])


# Singleton — shared across ingestion producers
watermark = EventTimeWatermark(lateness_ms=300)
watermark.register_source("simulator", stale_after_ms=5_000)
watermark.register_source("finnhub", stale_after_ms=10_000)
watermark.register_source("replay", stale_after_ms=60_000)
watermark.register_source("fred_macro", stale_after_ms=900_000)  # 15 min
