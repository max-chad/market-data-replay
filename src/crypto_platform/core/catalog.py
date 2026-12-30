from datetime import datetime, timezone
from enum import Enum

from pydantic import BaseModel, Field


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class VenueType(str, Enum):
    CEX = "cex"
    DEX = "dex"


class ChainFamily(str, Enum):
    EVM = "evm"
    SOLANA = "solana"
    TON = "ton"
    TRON = "tron"
    COSMOS = "cosmos"
    SUI = "sui"
    APTOS = "aptos"
    OTHER = "other"


class VenueCapability(str, Enum):
    DISCOVERY = "discovery"
    STREAMING = "streaming"
    BACKFILL = "backfill"
    TICKERS = "tickers"
    TRADES = "trades"
    ORDERBOOK = "orderbook"
    FUNDING = "funding"
    OPEN_INTEREST = "open_interest"
    LISTINGS = "listings"
    POOLS = "pools"
    TOKEN_FLOWS = "token_flows"


class Chain(BaseModel):
    id: str
    name: str
    family: ChainFamily
    native_symbol: str | None = None
    enabled: bool = True


class Venue(BaseModel):
    id: str
    name: str
    venue_type: VenueType
    website_url: str | None = None
    chain_id: str | None = None
    capabilities: list[VenueCapability] = Field(default_factory=list)
    enabled: bool = True


class Asset(BaseModel):
    id: str
    symbol: str
    name: str | None = None
    chain_id: str | None = None
    contract_address: str | None = None
    decimals: int | None = None
    aliases: list[str] = Field(default_factory=list)


class Instrument(BaseModel):
    id: str
    venue_id: str
    symbol: str
    base_asset_id: str
    quote_asset_id: str
    market_type: str = "spot"
    active: bool = True
    metadata: dict = Field(default_factory=dict)


class Pool(BaseModel):
    id: str
    venue_id: str
    chain_id: str
    address: str
    base_asset_id: str
    quote_asset_id: str
    fee_bps: float | None = None
    active: bool = True
    metadata: dict = Field(default_factory=dict)


class AliasMapping(BaseModel):
    alias: str
    asset_id: str
    venue_id: str | None = None
    instrument_id: str | None = None


class CatalogSnapshot(BaseModel):
    as_of: datetime = Field(default_factory=utcnow)
    chains: list[Chain] = Field(default_factory=list)
    venues: list[Venue] = Field(default_factory=list)
    assets: list[Asset] = Field(default_factory=list)
    instruments: list[Instrument] = Field(default_factory=list)
    pools: list[Pool] = Field(default_factory=list)
    aliases: list[AliasMapping] = Field(default_factory=list)
