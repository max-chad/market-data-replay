from datetime import datetime, timezone
from enum import Enum
from uuid import uuid4

from pydantic import BaseModel, Field

from crypto_platform.core.catalog import VenueType


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class EventType(str, Enum):
    TRADE = "trade"
    TICKER = "ticker"
    BEST_BID_ASK = "best_bid_ask"
    ORDERBOOK_SNAPSHOT = "orderbook_snapshot"
    FUNDING_RATE = "funding_rate"
    OPEN_INTEREST = "open_interest"
    LIQUIDATION = "liquidation"
    LISTING_STATUS = "listing_status"
    POOL_SWAP = "pool_swap"
    POOL_LIQUIDITY_CHANGE = "pool_liquidity_change"
    NEW_POOL = "new_pool"
    TOKEN_TRANSFER = "token_transfer"
    BRIDGE_FLOW = "bridge_flow"
    HOLDER_DELTA = "holder_delta"
    VENUE_STATUS = "venue_status"


class EventQualityFlags(BaseModel):
    delayed: bool = False
    synthetic_price: bool = False
    partial_book: bool = False
    replayed: bool = False
    degraded_source: bool = False
    metadata: dict = Field(default_factory=dict)


class NormalizedMarketEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    event_type: EventType
    ts_source: datetime = Field(default_factory=utcnow)
    ts_ingested: datetime = Field(default_factory=utcnow)
    venue_id: str
    venue_type: VenueType
    chain_id: str | None = None
    instrument_id: str | None = None
    base_asset_id: str | None = None
    quote_asset_id: str | None = None
    pool_id: str | None = None
    price: float | None = None
    mark_price: float | None = None
    index_price: float | None = None
    high_24h: float | None = None
    low_24h: float | None = None
    size: float | None = None
    side: str | None = None
    bid: float | None = None
    ask: float | None = None
    spread_bps: float | None = None
    liquidity_usd: float | None = None
    liquidity_change_usd: float | None = None
    liquidity_depth_usd: float | None = None
    funding_rate: float | None = None
    open_interest: float | None = None
    volume_24h: float | None = None
    liquidation_notional: float | None = None
    liquidation_count: float | None = None
    liquidation_side: str | None = None
    lp_change_usd: float | None = None
    peg_price: float | None = None
    tx_hash: str | None = None
    block_number: int | None = None
    wallet_address: str | None = None
    listing_status: str | None = None
    raw_ref: str | None = None
    quality_flags: EventQualityFlags = Field(default_factory=EventQualityFlags)
    metadata: dict = Field(default_factory=dict)


class DerivedMetrics(BaseModel):
    price_change_pct_5m: float | None = None
    price_change_pct_1h: float | None = None
    price_range_pct: float | None = None
    breakout_pct: float | None = None
    breakout_strength: float | None = None
    price_position_pct: float | None = None
    mark_index_basis_bps: float | None = None
    rolling_volume_5m: float | None = None
    rolling_volume_1h: float | None = None
    volume_spike_ratio: float | None = None
    volume_spike_delta: float | None = None
    volatility_1h: float | None = None
    synthetic_usd_price: float | None = None
    cross_venue_spread_bps: float | None = None
    spread_gap_bps: float | None = None
    connector_confidence: float = 1.0
    concentration_delta_pct: float | None = None
    funding_anomaly_score: float | None = None
    funding_basis_bps: float | None = None
    open_interest_anomaly_score: float | None = None
    open_interest_change_pct: float | None = None
    open_interest_to_volume_ratio: float | None = None
    depeg_distance_pct: float | None = None
    liquidity_change_usd: float | None = None
    liquidity_change_pct: float | None = None
    liquidity_depth_ratio: float | None = None
    low_liquidity_ratio: float | None = None
    liquidity_pressure_ratio: float | None = None
    liquidation_burst_score: float | None = None
    liquidation_notional_ratio: float | None = None
    lp_change_usd: float | None = None
    lp_change_pct: float | None = None
    whale_transfer_usd: float | None = None
    bridge_flow_usd: float | None = None
    smart_money_score: float | None = None
    supply_change_pct: float | None = None
    metadata: dict = Field(default_factory=dict)


class EnrichedMarketEvent(BaseModel):
    event: NormalizedMarketEvent
    metrics: DerivedMetrics = Field(default_factory=DerivedMetrics)
