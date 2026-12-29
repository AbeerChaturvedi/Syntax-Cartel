"""Measure the in-process tracker alone. No network, models or persistence."""
import json
import platform
import time

from ingestion.watermark import EventTimeWatermark


def trial(count=10000):
    tracker = EventTimeWatermark(300)
    durations = []
    accepted = 0
    for i in range(count):
        # A duplicate, an older in-window value and a late value every ten messages.
        stamp = 10000 + i * 10 - {7: 10, 8: 25, 9: 500}.get(i % 10, 0)
        tick = {"epoch_ms": stamp, "assets": {"DEMO": {"price": 100 + i}}}
        start = time.perf_counter_ns()
        event = tracker.ingest("sample", tick)
        durations.append(time.perf_counter_ns() - start)
        accepted += event["advances_source"]
    if accepted != 7 * (count // 10):
        raise RuntimeError("Unexpected number of accepted ticks")
    return {"messages": count, "accepted": accepted,
            "p95_us": sorted(durations)[(count * 95 // 100) - 1] / 1000,
            "calls_per_timed_second": round(count * 1e9 / sum(durations))}


if __name__ == "__main__":
    print(json.dumps({"python": platform.python_version(), "os": platform.system(),
                      "runs": [trial() for _ in range(3)]}))
