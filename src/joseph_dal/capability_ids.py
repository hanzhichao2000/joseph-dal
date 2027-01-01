"""Capability cutover identities; historical receipts retain their original IDs."""

from types import MappingProxyType

SPOT_BAR = "spot-bar"
SPOT_BAR_MINUTE = "spot-bar-minute"
FUTURE_BAR = "future-bar"
FUTURE_BAR_MINUTE = "future-bar-minute"
FUTURE_CONTRACT_CATALOG = "future-contract-catalog"
CONTRACT_OBSERVATION = "contract-observation"
EXECUTION_COSTS = "execution-costs"
EXECUTION_TERMS = "execution-terms"
TRADING_CALENDAR = "trading-calendar"
CORPORATE_ACTION = "corporate-action"
SECURITY_STATUS = "security-status"
FUTURE_CONTRACT_AUTHORITY = "future-contract-authority"
INDEX_CONSTITUENTS = "index-constituents"
FUTURE_MEMBER_POSITIONS = "future-member-positions"
CUSTOMIZED_DATA = "customized-data"
FUTURES_OPEN = "futures_open"

CRYPTO_SPOT_MINUTE = "crypto-spot-bar-minute"
CRYPTO_SPOT_TRADE = "crypto-spot-raw-trade"
CRYPTO_PERPETUAL_TRADE_MINUTE = "crypto-perpetual-trade-bar-minute"
CRYPTO_PERPETUAL_MARK_MINUTE = "crypto-perpetual-mark-bar-minute"
CRYPTO_PERPETUAL_INDEX_MINUTE = "crypto-perpetual-index-bar-minute"
CRYPTO_PERPETUAL_FUNDING = "crypto-perpetual-funding-rate"
CRYPTO_MINUTE_IDS = frozenset(
    {
        CRYPTO_SPOT_MINUTE,
        CRYPTO_PERPETUAL_TRADE_MINUTE,
        CRYPTO_PERPETUAL_MARK_MINUTE,
        CRYPTO_PERPETUAL_INDEX_MINUTE,
    }
)
CRYPTO_SPOT_PAIR_IDS = frozenset({CRYPTO_SPOT_MINUTE, CRYPTO_SPOT_TRADE})
CRYPTO_HISTORY_IDS = CRYPTO_MINUTE_IDS | CRYPTO_SPOT_PAIR_IDS | {CRYPTO_PERPETUAL_FUNDING}

RETIRED_CAPABILITY_IDS = frozenset(
    {"futures_bars", "research-decision-clock", "research-futures-day"}
)

CANONICAL_CAPABILITY_IDS = MappingProxyType(
    {
        "daily_bars": SPOT_BAR,
        "contract-day": FUTURE_BAR,
        "contract-bars-5m": FUTURE_BAR_MINUTE,
        "index_bars": SPOT_BAR,
        "index-bar": SPOT_BAR,
        "index-bars-5m": SPOT_BAR_MINUTE,
        "index-bar-minute": SPOT_BAR_MINUTE,
        "local-daily": CUSTOMIZED_DATA,
        "contract-catalog": FUTURE_CONTRACT_CATALOG,
        "contract-authority": FUTURE_CONTRACT_AUTHORITY,
        "trading_calendar": TRADING_CALENDAR,
        "index_constituents": INDEX_CONSTITUENTS,
        "futures-member-positions": FUTURE_MEMBER_POSITIONS,
        "execution-costs": EXECUTION_COSTS,
        "contract-observation": CONTRACT_OBSERVATION,
    }
)

# Capabilities whose coverage cells carry an explicit positive interval in minutes.
MINUTE_CAPABILITY_IDS = CRYPTO_MINUTE_IDS | {FUTURE_BAR_MINUTE, SPOT_BAR_MINUTE}

# Previously issued minute revisions carry their own interval in each coverage cell.
LEGACY_EXPLICIT_MINUTE_IDS = frozenset({"index-bar-minute"})

# Historical five-minute capability IDs retain their receipt identity and read at interval 5.
LEGACY_MINUTE_INTERVALS = MappingProxyType(
    {
        "contract-bars-5m": 5,
        "index-bars-5m": 5,
    }
)


def retired_replacement(capability_id: str) -> str | None:
    """Return the canonical replacement for a known retired alias, else ``None``."""
    replacement = CANONICAL_CAPABILITY_IDS.get(capability_id)
    if replacement is None or replacement == capability_id:
        return None
    return replacement


def retired_capability_error(capability_id: str) -> str | None:
    """Return the diagnostics for a retired capability ID, or ``None``."""
    if capability_id in RETIRED_CAPABILITY_IDS:
        return f"retired capability {capability_id!r} is unsupported"
    replacement = retired_replacement(capability_id)
    if replacement is not None:
        return f"retired capability {capability_id!r}; use {replacement!r}"
    return None


def legacy_implied_interval(capability_id: str) -> int | None:
    """Return a historical alias's implied minute interval, else ``None``."""
    return LEGACY_MINUTE_INTERVALS.get(capability_id)
