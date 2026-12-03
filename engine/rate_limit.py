"""Rate limiting helper wrapping `slowapi` with graceful fallback when absent."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

try:
    from slowapi import Limiter
    from slowapi.util import get_remote_address

    limiter = Limiter(key_func=get_remote_address)
    HAS_SLOWAPI = True
except ImportError:  # pragma: no cover - fallback when slowapi is absent in minimal test env
    HAS_SLOWAPI = False

    class _NoOpLimiter:
        def limit(self, _rule: str) -> Callable[[Any], Any]:
            def decorator(fn: Any) -> Any:
                return fn

            return decorator

    limiter = _NoOpLimiter()  # type: ignore[assignment]
