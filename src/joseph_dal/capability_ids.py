"""Capability cutover identities; historical receipts retain their original IDs."""

from types import MappingProxyType

CANONICAL_CAPABILITY_IDS = MappingProxyType(
    {
        "daily_bars": "spot-bar",
        "contract-day": "future-bar",
        "contract-bars-5m": "future-bar-minute",
        "index_bars": "spot-bar",
        "index-bar": "spot-bar",
        "index-bars-5m": "spot-bar-minute",
        "index-bar-minute": "spot-bar-minute",
        "local-daily": "customized-data",
        "contract-catalog": "future-contract-catalog",
        "contract-authority": "future-contract-authority",
        "trading_calendar": "trading-calendar",
        "index_constituents": "index-constituents",
        "futures-member-positions": "future-member-positions",
        "execution-costs": "execution-costs",
        "contract-observation": "contract-observation",
    }
)

# Capabilities whose coverage cells carry an explicit positive interval in minutes.
MINUTE_CAPABILITY_IDS = frozenset({"future-bar-minute", "spot-bar-minute"})

# Previously issued minute revisions carry their own interval in each coverage cell.
LEGACY_EXPLICIT_MINUTE_IDS = frozenset({"index-bar-minute"})

# Historical five-minute capability IDs retain their receipt identity and read at interval 5.
LEGACY_MINUTE_INTERVALS = MappingProxyType(
    {
        "contract-bars-5m": 5,
        "index-bars-5m": 5,
    }
)
