"""Pick the market data source from the environment (PLAN §5)."""
from __future__ import annotations

import logging
import os

from .cache import PriceCache
from .interface import MarketDataSource

log = logging.getLogger(__name__)


def create_market_data_source(cache: PriceCache, *, api_key: str | None = None,
                              **kwargs) -> MarketDataSource:
    """MASSIVE_API_KEY set and non-blank -> Massive; otherwise the simulator.
    Reads the env when CALLED, so load_dotenv() in main.py only has to run before the lifespan.
    `api_key` overrides the environment (tests); kwargs go to the source constructor."""
    key = (api_key if api_key is not None else os.getenv("MASSIVE_API_KEY", "")).strip()
    if key:
        from .massive_client import MassiveClient
        from .massive_source import MassiveDataSource
        log.info("Market data source: Massive API")
        return MassiveDataSource(cache, client=MassiveClient(key), **kwargs)
    from .simulator import SimulatorDataSource
    log.info("Market data source: simulator")
    return SimulatorDataSource(cache, **kwargs)
