from redis.asyncio import Redis, from_url

from packages.nexus_core.config import get_settings

settings = get_settings()

redis_client: Redis = from_url(
    settings.redis_url,
    encoding="utf-8",
    decode_responses=True,
    max_connections=20,
)


async def get_redis() -> Redis:
    """Return the shared Redis client."""
    return redis_client


async def verify_redis_connection() -> bool:
    """Verify that Redis is reachable."""
    return bool(await redis_client.ping())


async def close_redis() -> None:
    """Close the Redis connection pool."""
    await redis_client.aclose()
