"""Domain-aligned FastAPI routers extracted from ``api/routes.py``."""

from .backtest_data import router as backtest_data_router
from .financials import router as financials_router
from .system import router as system_router
from .instruments import router as instruments_router
from .research_industry import router as research_industry_router
from .research_commodity import router as research_commodity_router
from .research import router as research_router
from .research_engine import router as research_engine_router
from .quotes import router as quotes_router
from .corporate_actions import router as corporate_actions_router
from .market_data import router as market_data_router

DOMAIN_ROUTERS = (
    backtest_data_router,
    financials_router,
    system_router,
    instruments_router,
    research_industry_router,
    research_commodity_router,
    research_router,
    research_engine_router,
    quotes_router,
    corporate_actions_router,
    market_data_router,
)

__all__ = [
    "DOMAIN_ROUTERS",
    "backtest_data_router",
    "financials_router",
    "system_router",
    "instruments_router",
    "research_industry_router",
    "research_commodity_router",
    "research_router",
    "research_engine_router",
    "quotes_router",
    "corporate_actions_router",
    "market_data_router",
]
