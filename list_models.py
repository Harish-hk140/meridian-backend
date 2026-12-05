"""List available Groq models. Run with: python list_models.py"""
import asyncio, os
from pathlib import Path

for line in (Path(__file__).parent / ".env").read_text().splitlines():
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())

async def main():
    from groq import AsyncGroq
    client = AsyncGroq(api_key=os.environ["GROQ_API_KEY"])
    models = await client.models.list()
    for m in sorted(models.data, key=lambda x: x.id):
        print(m.id)

asyncio.run(main())
