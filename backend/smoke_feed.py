"""Check a running loopback simulator, its dashboard socket and persisted tick."""
import asyncio
import math

import aiohttp
from db.connection import close_pool, get_pool


async def check():
    async with aiohttp.ClientSession(base_url="http://127.0.0.1:8000") as session:
        for _ in range(60):
            try:
                async with session.get("/health") as response:
                    response.raise_for_status()
                    status = await response.json()
                if all(status["checks"][k] for k in ("pipeline", "redis", "postgresql")):
                    break
            except aiohttp.ClientConnectionError:
                pass
            await asyncio.sleep(1)
        else:
            raise RuntimeError("Service dependencies did not become healthy")

        async with session.ws_connect("/ws/dashboard") as ws:
            first = await ws.receive_json(timeout=25)
            second = await ws.receive_json(timeout=25)
            if not first["epoch_ms"] < second["epoch_ms"]:
                raise RuntimeError("Dashboard time failed to advance")
            score = second["scores"]["combined_anomaly"]
            if not math.isfinite(score) or not 0 <= score <= 1:
                raise RuntimeError("Invalid combined score")
        pool = await get_pool()
        try:
            for _ in range(30):
                count = await pool.fetchval(
                    """SELECT count(*) FROM fact_market_metrics JOIN dim_time USING(time_id)
                       WHERE epoch_ms=$1 AND price > 0 AND anomaly_score_combined IS NOT NULL""",
                    second["epoch_ms"],
                )
                if count:
                    print(f"Two advancing WebSocket frames, {count} persisted asset observations")
                    return
                await asyncio.sleep(0.5)
            raise RuntimeError("Dashboard tick missing from PostgreSQL")
        finally:
            await close_pool()


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(check(), timeout=120))
