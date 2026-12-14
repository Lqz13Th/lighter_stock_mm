use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

pub type PairId = u64;
pub type ClientOrderId = u64;

/// Lighter can serialize a size such as `0.000370` as a longer decimal
/// approximation. Keep accounting comparisons tolerant to that wire-format
/// difference while still rejecting meaningful overfills.
pub fn quantity_matches(left: Decimal, right: Decimal) -> bool {
    (left - right).abs() <= Decimal::new(1, 12)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Bid,
    Ask,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderPhase {
    Planned,
    Pending,
    Live,
    Partial,
    Filled,
    Canceled,
    Rejected,
    Unknown,
}

impl OrderPhase {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Filled | Self::Canceled | Self::Rejected)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Leg {
    pub attempts: Vec<ClientOrderId>,
    pub filled: Decimal,
    pub notional: Decimal,
    /// Positive cost, negative rebate, denominated in the quote currency.
    pub fee_quote: Decimal,
    pub fee_known: bool,
    pub fee_raw: i64,
}

impl Default for Leg {
    fn default() -> Self {
        Self {
            attempts: Vec::new(),
            filled: Decimal::ZERO,
            notional: Decimal::ZERO,
            fee_quote: Decimal::ZERO,
            fee_known: true,
            fee_raw: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderPair {
    pub id: PairId,
    pub instrument: String,
    pub target_quantity: Decimal,
    #[serde(default)]
    pub spread_bps: u32,
    pub created_at_us: u64,
    pub bid: Leg,
    pub ask: Leg,
    pub completed_at_us: Option<u64>,
}

impl OrderPair {
    pub fn leg(&self, side: Side) -> &Leg {
        match side {
            Side::Bid => &self.bid,
            Side::Ask => &self.ask,
        }
    }

    pub fn leg_mut(&mut self, side: Side) -> &mut Leg {
        match side {
            Side::Bid => &mut self.bid,
            Side::Ask => &mut self.ask,
        }
    }

    pub fn complete(&self) -> bool {
        quantity_matches(self.bid.filled, self.target_quantity)
            && quantity_matches(self.ask.filled, self.target_quantity)
    }

    pub fn realized_pair_pnl(&self) -> Option<Decimal> {
        if !self.complete() {
            return Some(Decimal::ZERO);
        }
        if !self.bid.fee_known || !self.ask.fee_known {
            return None;
        }
        Some(self.ask.notional - self.bid.notional - self.ask.fee_quote - self.bid.fee_quote)
    }

    pub fn unmatched_exposure(&self) -> Decimal {
        let exposure = self.bid.filled - self.ask.filled;
        if exposure.abs() <= Decimal::new(1, 12) {
            Decimal::ZERO
        } else {
            exposure
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderAttempt {
    pub client_id: ClientOrderId,
    pub pair_id: PairId,
    pub side: Side,
    pub quantity: Decimal,
    pub limit_price: Decimal,
    pub exchange_id: Option<String>,
    pub phase: OrderPhase,
    pub updated_at_us: u64,
    /// Order stream is a reconciliation check; only execution records book PnL.
    pub reported_filled: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fill {
    pub instrument: String,
    pub execution_id: String,
    pub exchange_order_id: String,
    pub client_id: Option<ClientOrderId>,
    pub side: Side,
    pub quantity: Decimal,
    pub price: Decimal,
    pub fee_quote: Decimal,
    pub fee_raw: i64,
    pub timestamp_us: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BookKind {
    Snapshot,
    Incremental,
    Bbo,
    Heartbeat,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: Decimal,
    pub quantity: Decimal,
    pub delete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketEvent {
    pub instrument: String,
    pub kind: BookKind,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub sequence_previous: Option<u64>,
    pub sequence: Option<u64>,
    pub timestamp_us: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookState {
    pub bids: BTreeMap<Decimal, Decimal>,
    pub asks: BTreeMap<Decimal, Decimal>,
    pub sequence: Option<u64>,
    pub received_at_us: u64,
    pub stale: bool,
    pub initialized: bool,
}

impl BookState {
    pub fn best_bid(&self) -> Option<Decimal> {
        self.bids.last_key_value().map(|(p, _)| *p)
    }
    pub fn best_ask(&self) -> Option<Decimal> {
        self.asks.first_key_value().map(|(p, _)| *p)
    }
}

impl Fill {
    pub fn key(&self) -> String {
        format!("{}:{}:{:?}", self.instrument, self.execution_id, self.side)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccountEvent {
    BaselinePosition {
        instrument: String,
        size: Decimal,
        timestamp_us: u64,
    },
    PairCreated {
        id: PairId,
        instrument: String,
        quantity: Decimal,
        #[serde(default)]
        spread_bps: u32,
        timestamp_us: u64,
    },
    OrderPlanned(OrderAttempt),
    DynamicMarketOrderPlanned(OrderAttempt),
    OrderUpdated {
        client_id: ClientOrderId,
        exchange_id: String,
        phase: OrderPhase,
        cumulative_filled: Decimal,
        timestamp_us: u64,
    },
    Fill(Fill),
    DynamicStop {
        pair_id: PairId,
        retry_after_us: u64,
    },
    DynamicRecoveryComplete {
        pair_id: PairId,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Engine {
    pub books: BTreeMap<String, BookState>,
    pub pairs: BTreeMap<PairId, OrderPair>,
    pub orders: BTreeMap<ClientOrderId, OrderAttempt>,
    /// Authoritative fill ledger, including records that cannot yet be mapped.
    pub fills: BTreeMap<String, Fill>,
    pub pending_fills: BTreeMap<String, Fill>,
    pub baseline_positions: BTreeMap<String, Decimal>,
    pub dynamic_stops: BTreeMap<PairId, u64>,
    pub dynamic_recovered_through: PairId,
    pub dynamic_market_orders: std::collections::BTreeSet<ClientOrderId>,
}
