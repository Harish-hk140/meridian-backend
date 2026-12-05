"""
Shared Groq client.

All agents import `groq_chat()` from here — one place to swap the model,
adjust retry logic, or add token counting later.
"""
from __future__ import annotations

import logging
from typing import Any

from groq import AsyncGroq

from app.core.config import settings

logger = logging.getLogger(__name__)

# Model used for all agent calls.
# Using openai/gpt-oss-120b — the best available model on this Groq account.
_MODEL = "openai/gpt-oss-120b"

_client: AsyncGroq | None = None


def _get_client() -> AsyncGroq:
    global _client
    # Always read the current key from settings so a server restart picks it up
    current_key = settings.groq_api_key
    if not current_key:
        raise RuntimeError(
            "GROQ_API_KEY is not set. Add it to backend/.env before using AI agents."
        )
    # Re-create client if key changed (e.g. after .env update + restart)
    if _client is None:
        _client = AsyncGroq(api_key=current_key)
    return _client


async def groq_chat(
    messages: list[dict[str, str]],
    *,
    temperature: float = 0.2,
    max_tokens: int = 512,
) -> str:
    """
    Send a chat completion request to Groq and return the assistant reply text.

    Raises RuntimeError if the API key is missing.
    Raises groq.APIError on API failures (callers should handle or let bubble).
    """
    client = _get_client()
    response = await client.chat.completions.create(
        model=_MODEL,
        messages=messages,  # type: ignore[arg-type]
        temperature=temperature,
        max_tokens=max_tokens,
    )
    content = response.choices[0].message.content or ""
    logger.debug("Groq response (%d tokens): %s", response.usage.total_tokens if response.usage else 0, content[:120])
    return content.strip()
