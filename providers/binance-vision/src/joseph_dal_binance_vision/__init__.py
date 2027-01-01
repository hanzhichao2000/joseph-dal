"""Six independent DAL registrations for verified Binance Vision history."""

from joseph_dal.row_provider import RowProviderFactory

from .perpetual import perpetual_funding as _perpetual_funding
from .perpetual import perpetual_index as _perpetual_index
from .perpetual import perpetual_mark as _perpetual_mark
from .perpetual import perpetual_trade as _perpetual_trade
from .spot import spot_minute as _spot_minute
from .spot import spot_trades as _spot_trades

spot_minute = RowProviderFactory(
    "binance-vision-spot-minute", "crypto-spot-bar-minute", _spot_minute
)
spot_trades = RowProviderFactory(
    "binance-vision-spot-trades", "crypto-spot-raw-trade", _spot_trades
)
perpetual_trade = RowProviderFactory(
    "binance-vision-perpetual-trade-minute", "crypto-perpetual-trade-bar-minute", _perpetual_trade
)
perpetual_mark = RowProviderFactory(
    "binance-vision-perpetual-mark-minute", "crypto-perpetual-mark-bar-minute", _perpetual_mark
)
perpetual_index = RowProviderFactory(
    "binance-vision-perpetual-index-minute", "crypto-perpetual-index-bar-minute", _perpetual_index
)
perpetual_funding = RowProviderFactory(
    "binance-vision-perpetual-funding", "crypto-perpetual-funding-rate", _perpetual_funding
)
DAL_PROVIDERS = {
    factory.provider_id: factory
    for factory in (
        spot_minute,
        spot_trades,
        perpetual_trade,
        perpetual_mark,
        perpetual_index,
        perpetual_funding,
    )
}
