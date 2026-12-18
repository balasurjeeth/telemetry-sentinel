import asyncio
import random
import time
from datetime import datetime, timezone

import httpx


async def main() -> None:
    url = "http://127.0.0.1:8000/api/telemetry"
    async with httpx.AsyncClient(timeout=5) as client:
        index = 0
        while True:
            current = random.gauss(2.4, 0.08)
            temperature = random.gauss(42, 0.3)
            if index and index % 400 == 0:
                current += 3.0
                temperature += 12.0
            timestamp = datetime.now(timezone.utc).isoformat()
            device_uptime_ms = index * 100
            response = await client.post(
                url,
                json={
                    "points": [
                        {
                            "sensor_id": "motor-1",
                            "metric": "current",
                            "value": round(current, 3),
                            "timestamp": timestamp,
                            "device_uptime_ms": device_uptime_ms,
                            "host_monotonic_ns": time.monotonic_ns(),
                        },
                        {
                            "sensor_id": "motor-1",
                            "metric": "temperature",
                            "value": round(temperature, 3),
                            "timestamp": timestamp,
                            "device_uptime_ms": device_uptime_ms,
                            "host_monotonic_ns": time.monotonic_ns(),
                        },
                    ]
                },
            )
            response.raise_for_status()
            result = response.json()
            if result["dropped"]:
                print(
                    f"Ingestion pressure: dropped {result['dropped']} queued sample(s); "
                    f"{result['total_dropped']} dropped since startup"
                )
            index += 1
            await asyncio.sleep(0.1)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
