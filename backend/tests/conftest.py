import asyncio
import time


async def until(pred, timeout: float = 1.0, poll: float = 0.005) -> None:
    """Await until `pred()` is truthy, failing the test after `timeout` seconds."""
    deadline = time.monotonic() + timeout
    while not pred():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(poll)
