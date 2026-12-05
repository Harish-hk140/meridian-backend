"""Quick Groq connectivity test. Run with: python test_groq.py"""
import asyncio
import os
import sys

# Load .env manually
from pathlib import Path
env_file = Path(__file__).parent / ".env"
for line in env_file.read_text().splitlines():
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())

api_key = os.environ.get("GROQ_API_KEY", "")
print(f"Key starts with: {api_key[:8]}... length={len(api_key)}")

async def test():
    from groq import AsyncGroq
    client = AsyncGroq(api_key=api_key)
    try:
        resp = await client.chat.completions.create(
            model="openai/gpt-oss-120b",
            messages=[{"role": "user", "content": "Say OK"}],
            max_tokens=5,
        )
        print("SUCCESS:", resp.choices[0].message.content)
    except Exception as e:
        print(f"FAILED: {type(e).__name__}: {e}")

asyncio.run(test())
