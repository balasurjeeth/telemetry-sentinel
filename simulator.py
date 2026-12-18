import asyncio
import random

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
            response = await client.post(
                url,
                json={
                    "points": [
                        {"sensor_id": "motor-1", "metric": "current", "value": round(current, 3)},
                        {"sensor_id": "motor-1", "metric": "temperature", "value": round(temperature, 3)},
                    ]
                },
            )
            response.raise_for_status()
            index += 1
            await asyncio.sleep(0.1)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
