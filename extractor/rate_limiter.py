import asyncio
import time


class TokenBucketRateLimiter:
    def __init__(self, rate: float, max_tokens: float = 0):
        """Token bucket rate limiter for async code.

        Args:
            rate: Tokens replenished per second.
            max_tokens: Maximum burst capacity. Defaults to rate
                (one second of burst).
        """
        self._rate = rate
        self._max_tokens = max_tokens if max_tokens > 0 else rate
        self._tokens = self._max_tokens
        self._last_refill = time.monotonic()
        self._lock = asyncio.Lock()

    def _refill(self) -> None:
        """Add tokens based on elapsed time since last refill."""
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._tokens = min(
            self._max_tokens,
            self._tokens + elapsed * self._rate,
        )
        self._last_refill = now

    async def acquire(self) -> float:
        """Wait until a token is available, then consume one.

        Returns:
            The number of seconds spent waiting (0.0 if no wait was needed).
        """
        waited = 0.0
        while True:
            async with self._lock:
                self._refill()
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return waited
                deficit = 1.0 - self._tokens
                sleep_time = deficit / self._rate

            await asyncio.sleep(sleep_time)
            waited += sleep_time
