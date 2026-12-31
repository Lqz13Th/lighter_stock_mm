use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    time::{Duration, Instant},
};

use extrema_infra::{arch::market_assets::api_general::OrderParams, prelude::*};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use super::{
    base::{Config, StockMm, decimal},
    state::{
        AccountEvent, Engine, Leg, OrderAttempt, OrderPair, OrderPhase, Side, quantity_matches,
    },
};

const MARKET: &str = "@181";
const SLOT_BASE: u32 = 1000;
const SLOT_COUNT: usize = 6;
const RECOVERY: u32 = SLOT_BASE + SLOT_COUNT as u32;
const REFERENCE_PRICE: u32 = 26_000;
const BAR_US: u64 = 180_000_000;
const SECOND_US: u64 = 1_000_000;
const MAX_BOOK_AGE_US: u64 = 2 * SECOND_US;
const STOP_PAUSE_US: u64 = 15 * SECOND_US;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DynamicConfig {
    pub request_limit_per_min: usize,
    pub entry_notional: Decimal,
    pub natr_multipliers: [Decimal; 3],
    pub max_inventory_q: u32,
    pub entry_refresh_sec: u64,
    pub take_profit_ticks: u32,
    pub stop_loss_ticks: u32,
    pub executor_timeout_sec: u64,
    pub buffer_ticks: u32,
    pub lookback_ms: u64,
    pub cancel_projection_ms: Decimal,
}

impl DynamicConfig {
    pub(super) fn validate(&self, config: &Config) -> Result<(), String> {
        if config.instruments != [MARKET]
            || (config.live_order_submission && !config.private_streams)
            || (config.private_streams && config.reconcile_interval_sec < 30)
        {
            return Err("US100 Dynamic requires @181, private streams for live execution and at least 30s between REST checks".into());
        }
        if !(9..=40).contains(&self.request_limit_per_min)
            || self.entry_notional <= Decimal::ZERO
            || self.max_inventory_q == 0
            || self.natr_multipliers.iter().any(|x| *x <= Decimal::ZERO)
            || !self.natr_multipliers.windows(2).all(|x| x[0] < x[1])
            || self.entry_refresh_sec == 0
            || self.executor_timeout_sec <= self.entry_refresh_sec
            || self.executor_timeout_sec > 86_400
            || self.take_profit_ticks == 0
            || self.stop_loss_ticks == 0
            || self.buffer_ticks == 0
            || !(1..=1_000).contains(&self.lookback_ms)
            || self.cancel_projection_ms <= Decimal::ZERO
        {
            return Err("invalid US100 Dynamic configuration".into());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Action {
    Entry,
    Exit,
    Refresh,
    Cancel,
}

#[derive(Clone, Default)]
struct RequestBudget {
    sent: VecDeque<(Instant, Action)>,
}

impl RequestBudget {
    fn allows(&mut self, now: Instant, limit: usize, action: Action) -> bool {
        while self
            .sent
            .front()
            .is_some_and(|(sent, _)| now.duration_since(*sent) >= Duration::from_secs(60))
        {
            self.sent.pop_front();
        }
        let routine = matches!(action, Action::Entry | Action::Refresh);
        let create = matches!(action, Action::Entry | Action::Exit);
        let same_type = self
            .sent
            .iter()
            .filter(|(_, a)| matches!(a, Action::Entry | Action::Exit) == create)
            .count();
        self.sent.len() < limit - usize::from(routine) * 8
            && same_type < 40 - usize::from(action == Action::Entry) * 4
    }
}

#[derive(Clone, Copy)]
struct Bar {
    bucket: u64,
    high: f64,
    low: f64,
    close: f64,
}

impl Bar {
    fn new(bucket: u64, price: f64) -> Self {
        Self {
            bucket,
            high: price,
            low: price,
            close: price,
        }
    }
}

#[derive(Clone, Default)]
struct Candles {
    current: Option<Bar>,
    closed: VecDeque<Bar>,
    feature: Option<(Decimal, Decimal)>,
    last_trade_id: Option<u64>,
    last_filled_bucket: Option<u64>,
}

impl Candles {
    fn advance(&mut self, bucket: u64) {
        let Some(current) = self.current else { return };
        if bucket <= current.bucket {
            return;
        }
        if bucket - current.bucket > 142 {
            self.closed.clear();
            self.feature = None;
        } else {
            self.closed.push_back(current);
            for empty in current.bucket + 1..bucket {
                self.closed.push_back(Bar::new(empty, current.close));
            }
            while self.closed.len() > 142 {
                self.closed.pop_front();
            }
            self.feature = candle_feature(&self.closed);
        }
        self.current = Some(Bar::new(bucket, current.close));
    }

    fn trade(&mut self, bucket: u64, trade_id: u64, price: f64) {
        if !price.is_finite()
            || price <= 0.0
            || self.current.is_some_and(|bar| bucket < bar.bucket)
            || self.last_trade_id.is_some_and(|last| trade_id <= last)
        {
            return;
        }
        self.last_trade_id = Some(trade_id);
        self.advance(bucket);
        let bar = self.current.get_or_insert(Bar::new(bucket, price));
        // A carried close fills empty bars only. A real trade starts its own range.
        if self.last_filled_bucket != Some(bucket) {
            *bar = Bar::new(bucket, price);
        }
        self.last_filled_bucket = Some(bucket);
        bar.high = bar.high.max(price);
        bar.low = bar.low.min(price);
        bar.close = price;
    }
}

fn ema(input: &[f64], period: usize, alpha: f64) -> Vec<f64> {
    let first = period - 1;
    let mut out = vec![f64::NAN; input.len()];
    if input.len() >= period {
        out[first] = input[..period].iter().sum::<f64>() / period as f64;
        for i in period..input.len() {
            out[i] = alpha * input[i] + (1.0 - alpha) * out[i - 1];
        }
    }
    out
}

fn candle_feature(bars: &VecDeque<Bar>) -> Option<(Decimal, Decimal)> {
    if bars.len() < 50 {
        return None;
    }
    let close: Vec<_> = bars.iter().map(|bar| bar.close).collect();
    let tr: Vec<_> = bars
        .iter()
        .skip(1)
        .zip(&close)
        .map(|(bar, prev)| {
            (bar.high - bar.low)
                .max((bar.high - prev).abs())
                .max((bar.low - prev).abs())
        })
        .collect();
    let last = *close.last()?;
    let natr = ema(&tr, 14, 1.0 / 14.0).last()? / last;
    let fast = ema(&close, 21, 2.0 / 22.0);
    let slow = ema(&close, 42, 2.0 / 43.0);
    let macd: Vec<_> = fast.iter().zip(slow).skip(41).map(|(a, b)| a - b).collect();
    let mean = macd.iter().sum::<f64>() / macd.len() as f64;
    let sd =
        (macd.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (macd.len() - 1) as f64).sqrt();
    let tail = *macd.last()?;
    let signal = *ema(&macd, 9, 2.0 / 10.0).last()?;
    if sd <= 0.0 || natr <= 0.0 {
        return None;
    }
    let hist_sign = if tail - signal > 0.0 { 1.0 } else { -1.0 };
    let reference = last * (1.0 + (0.5 * (mean - tail) / sd + 0.5 * hist_sign) * natr / 2.0);
    Some((
        Decimal::try_from(reference).ok()?,
        Decimal::try_from(natr).ok()?,
    ))
}

#[derive(Clone, Copy)]
struct Quote {
    time: u64,
    bid: Decimal,
    ask: Decimal,
    bid_limit: Decimal,
    ask_limit: Decimal,
}

#[derive(Clone, Default)]
pub(super) struct DynamicState {
    candles: Candles,
    quotes: VecDeque<Quote>,
    slots: [Option<u64>; SLOT_COUNT],
    recovery: Option<u64>,
    reopen: [u64; SLOT_COUNT],
    pending_cancels: HashMap<u64, Instant>,
    risk_cancels: BTreeSet<u64>,
    uncertain: Option<u64>,
    restart_at: Option<Instant>,
    budget: RequestBudget,
}

impl DynamicState {
    pub(super) fn restore(engine: &Engine, enabled: bool) -> Result<Self, String> {
        let mut state = Self::default();
        for pair in engine.pairs.values() {
            let dynamic = (SLOT_BASE..=RECOVERY).contains(&pair.spread_bps);
            if enabled != dynamic {
                return Err("use a separate journal for the US100 Dynamic strategy".into());
            }
            if !enabled || pair.id <= engine.dynamic_recovered_through {
                continue;
            }
            if pair.spread_bps == RECOVERY {
                state.recovery = Some(pair.id);
            } else {
                state.slots[(pair.spread_bps - SLOT_BASE) as usize] = Some(pair.id);
            }
        }
        if enabled && !engine.orders.is_empty() {
            state.restart_at = Some(Instant::now() + Duration::from_secs(60));
        }
        Ok(state)
    }
}

fn opposite(side: Side) -> Side {
    match side {
        Side::Bid => Side::Ask,
        Side::Ask => Side::Bid,
    }
}

fn same_leg_reported(engine: &Engine, pair: &OrderPair, side: Side) -> bool {
    let leg = pair.leg(side);
    let reported = leg
        .attempts
        .iter()
        .map(|id| engine.orders[id].reported_filled)
        .sum();
    quantity_matches(leg.filled, reported)
}

impl StockMm {
    pub(super) fn dynamic_trade(&mut self, trade: &WsTrade, received_us: u64) {
        if self.config.dynamic.is_some() && trade.inst == MARKET {
            let cold = self.dynamic.candles.last_trade_id.is_none();
            self.dynamic
                .candles
                .trade(received_us / BAR_US, trade.trade_id, trade.price);
            if cold && self.dynamic.candles.last_trade_id.is_some() {
                info!(
                    instrument = MARKET,
                    "US100 Dynamic trade stream started candle warm-up"
                );
            }
        }
    }

    pub(super) fn dynamic_stream_reset(&mut self, task_id: u64) {
        if self.config.dynamic.is_none() {
            return;
        }
        match task_id {
            10 => {
                self.dynamic.quotes.clear();
                self.engine.books.remove(MARKET);
            },
            11..=13 => self.private_ready = false,
            14 => self.dynamic.candles = Candles::default(),
            _ => {},
        }
    }

    pub(super) async fn dynamic_book(&mut self, now: u64) {
        let Some(config) = self.config.dynamic.as_ref() else {
            return;
        };
        let Some(book) = self
            .engine
            .books
            .get(MARKET)
            .filter(|b| b.initialized && !b.stale)
        else {
            self.dynamic.quotes.clear();
            return;
        };
        let (Some(bid), Some(ask)) = (book.best_bid(), book.best_ask()) else {
            return;
        };
        if bid <= Decimal::ZERO || ask <= bid {
            self.dynamic.quotes.clear();
            return;
        }
        let history = &mut self.dynamic.quotes;
        if history.is_empty() {
            info!(instrument = MARKET, %bid, %ask, "US100 Dynamic first valid book");
        }
        let boundary = now.saturating_sub(config.lookback_ms * 1_000);
        while history.get(1).is_some_and(|past| past.time <= boundary) {
            history.pop_front();
        }
        let scale = config.cancel_projection_ms / Decimal::from(config.lookback_ms);
        let (up, down) = history.front().filter(|past| past.time <= boundary).map_or(
            (Decimal::ZERO, Decimal::ZERO),
            |past| {
                (
                    (bid - past.bid).max(Decimal::ZERO) * scale,
                    (past.ask - ask).max(Decimal::ZERO) * scale,
                )
            },
        );
        let buffer = self
            .instrument_info
            .get(MARKET)
            .map_or(Decimal::ONE, |info| decimal(info.tick_size))
            * Decimal::from(config.buffer_ticks);
        let quote = Quote {
            time: now,
            bid,
            ask,
            bid_limit: ask - buffer - down,
            ask_limit: bid + buffer + up,
        };
        history.push_back(quote);
        for (slot, pair) in self.dynamic.slots.into_iter().enumerate() {
            let Some(pair) = pair else { continue };
            let side = if slot < 3 { Side::Bid } else { Side::Ask };
            if let Some(order) = self.dynamic_order(pair, side) {
                let risky = match side {
                    Side::Bid => order.limit_price >= quote.bid_limit,
                    Side::Ask => order.limit_price <= quote.ask_limit,
                };
                if risky {
                    self.dynamic.risk_cancels.insert(order.client_id);
                }
            }
        }
        self.dynamic_cancel_risk().await;
    }

    async fn dynamic_cancel_risk(&mut self) {
        if !self.config.live_order_submission
            || self.cli.auth.is_none()
            || self
                .dynamic
                .restart_at
                .is_some_and(|at| Instant::now() < at)
        {
            return;
        }
        let ids: Vec<_> = self.dynamic.risk_cancels.iter().copied().collect();
        for id in ids {
            let Some(order) = self
                .engine
                .orders
                .get(&id)
                .filter(|order| !order.phase.terminal())
                .cloned()
            else {
                self.dynamic.risk_cancels.remove(&id);
                continue;
            };
            self.dynamic_cancel(&order, Action::Cancel).await;
        }
    }

    fn dynamic_actions_ready(&self) -> bool {
        self.config.live_order_submission
            && self.private_ready
            && self.zero_fee_ready
            && self
                .dynamic
                .restart_at
                .is_none_or(|at| Instant::now() >= at)
    }

    fn dynamic_order(&self, pair_id: u64, side: Side) -> Option<OrderAttempt> {
        self.engine.pairs[&pair_id]
            .leg(side)
            .attempts
            .last()
            .and_then(|id| self.engine.orders.get(id))
            .filter(|order| !order.phase.terminal())
            .cloned()
    }

    async fn dynamic_cancel(&mut self, order: &OrderAttempt, action: Action) {
        if self.engine.dynamic_market_orders.contains(&order.client_id) {
            return;
        }
        let Some(exchange_id) = order.exchange_id.as_deref().filter(|id| !id.is_empty()) else {
            return;
        };
        let now = Instant::now();
        if self.dynamic.pending_cancels.contains_key(&order.client_id)
            || !self.dynamic_allow(now, action)
        {
            return;
        }
        self.dynamic.budget.sent.push_back((now, action));
        self.dynamic.pending_cancels.insert(order.client_id, now);
        let wire_id = order.client_id.to_string();
        if let Err(error) = self
            .cli
            .cancel_order(MARKET, Some(exchange_id), Some(&wire_id))
            .await
        {
            warn!(
                ?error,
                client_id = order.client_id,
                "cancel outcome unknown; awaiting order reconciliation"
            );
        }
    }

    fn dynamic_allow(&mut self, now: Instant, action: Action) -> bool {
        self.config.dynamic.as_ref().is_some_and(|config| {
            self.dynamic
                .budget
                .allows(now, config.request_limit_per_min, action)
        })
    }

    async fn dynamic_place(&mut self, placement: Placement, now: u64) {
        let when = Instant::now();
        let action = if placement.tag.is_some() {
            Action::Entry
        } else {
            Action::Exit
        };
        let unreconciled_submission = self
            .dynamic
            .slots
            .into_iter()
            .flatten()
            .chain(self.dynamic.recovery)
            .any(|id| {
                [Side::Bid, Side::Ask].into_iter().any(|side| {
                    self.dynamic_order(id, side).is_some_and(|order| {
                        order.phase == OrderPhase::Planned
                            && now.saturating_sub(order.updated_at_us) >= 3 * SECOND_US
                    })
                })
            });
        if self.dynamic.uncertain.is_some()
            || unreconciled_submission
            || !self.dynamic_allow(when, action)
        {
            return;
        }
        let pair_id = match placement.tag {
            Some(tag) => match self.create_pair(MARKET, placement.size, tag, now) {
                Ok(id) => {
                    self.dynamic.slots[(tag - SLOT_BASE) as usize] = Some(id);
                    id
                },
                Err(error) => {
                    warn!(%error, "dynamic executor journal failed");
                    return;
                },
            },
            None => placement.pair_id,
        };
        // Avoid reusing small sequential IDs from the account's earlier journal.
        let client_id = self.engine.next_client_order_id().max(now / 10);
        let planned = OrderAttempt {
            client_id,
            pair_id,
            side: placement.side,
            quantity: placement.size,
            limit_price: placement.price,
            exchange_id: None,
            phase: OrderPhase::Planned,
            updated_at_us: now,
            reported_filled: Decimal::ZERO,
        };
        let event = if placement.market {
            AccountEvent::DynamicMarketOrderPlanned(planned)
        } else {
            AccountEvent::OrderPlanned(planned)
        };
        if let Err(error) = self.record(event) {
            warn!(%error, pair_id, "dynamic order intent journal failed");
            return;
        }
        self.dynamic.budget.sent.push_back((Instant::now(), action));
        let params = OrderParams {
            inst: MARKET.into(),
            side: if placement.side == Side::Bid {
                OrderSide::BUY
            } else {
                OrderSide::SELL
            },
            order_type: if placement.market {
                OrderType::Market
            } else {
                OrderType::PostOnly
            },
            price: Some(placement.price.to_string()),
            size: placement.size.to_string(),
            client_order_id: Some(client_id.to_string()),
            reduce_only: Some(placement.reduce_only),
            ..Default::default()
        };
        if let Err(error) = self.cli.place_order(params).await {
            self.dynamic.uncertain = Some(client_id);
            warn!(
                ?error,
                client_id,
                pair_id,
                "dynamic submission outcome unknown; suspending new orders until reconciled"
            );
        } else {
            info!(pair_id, client_id, side = ?placement.side, price = %placement.price, size = %placement.size, market = placement.market, "dynamic order submitted");
        }
    }

    pub(super) fn dynamic_order_seen(&mut self, client_id: u64, from_rest: bool) {
        let Some(order) = self.engine.orders.get(&client_id) else {
            return;
        };
        if order.phase.terminal() {
            self.dynamic.pending_cancels.remove(&client_id);
            self.dynamic.risk_cancels.remove(&client_id);
        } else if from_rest
            && matches!(order.phase, OrderPhase::Live | OrderPhase::Partial)
            && self
                .dynamic
                .pending_cancels
                .get(&client_id)
                .is_some_and(|sent| sent.elapsed() >= Duration::from_secs(2))
        {
            self.dynamic.pending_cancels.remove(&client_id);
        }
        if self.dynamic.uncertain == Some(client_id)
            && order.exchange_id.as_ref().is_some_and(|id| !id.is_empty())
        {
            self.dynamic.uncertain = None;
        }
    }

    pub(super) async fn reconcile_dynamic_orders(&mut self) -> bool {
        if self.config.dynamic.is_none() {
            return true;
        }
        let ids: Vec<i64> = self
            .engine
            .orders
            .values()
            .filter(|order| !order.phase.terminal())
            .map(|order| order.client_id as i64)
            .collect();
        if ids.is_empty() {
            return true;
        }
        let orders = match self.cli.get_orders_by_client_ids(&ids).await {
            Ok(orders) => orders,
            Err(error) => {
                warn!(?error, "dynamic order reconciliation failed");
                return false;
            },
        };
        let mut valid = true;
        for order in orders {
            let Some(id) = order
                .cli_order_id
                .as_deref()
                .and_then(|value| value.parse::<u64>().ok())
            else {
                continue;
            };
            let phase = Self::dynamic_phase(order.order_status);
            if let Err(error) = self.record(AccountEvent::OrderUpdated {
                client_id: id,
                exchange_id: order.order_id,
                phase,
                cumulative_filled: decimal(order.executed_size),
                timestamp_us: order.update_time,
            }) {
                warn!(%error, id, "dynamic order status rejected");
                valid = false;
            } else {
                self.dynamic_order_seen(id, true);
            }
        }
        valid && self.dynamic.uncertain.is_none()
    }

    pub(super) fn dynamic_phase(status: OrderStatus) -> OrderPhase {
        match status {
            OrderStatus::Live => OrderPhase::Live,
            OrderStatus::PartiallyFilled => OrderPhase::Partial,
            OrderStatus::Filled => OrderPhase::Filled,
            OrderStatus::Canceled | OrderStatus::Expired => OrderPhase::Canceled,
            OrderStatus::Rejected => OrderPhase::Rejected,
            _ => OrderPhase::Unknown,
        }
    }

    pub(super) async fn dynamic_tick(&mut self, now: u64) {
        let Some(config) = self.config.dynamic.clone() else {
            return;
        };
        self.dynamic.candles.advance(now / BAR_US);
        self.dynamic_cancel_risk().await;
        self.dynamic_cycle(now, &config, false).await;
    }

    /// Account streams can arrive in either order. Only revisit existing
    /// inventory here. Never launch entries, refresh quotes or run recovery.
    pub(super) async fn dynamic_fill_tick(&mut self, now: u64) {
        if let Some(config) = self.config.dynamic.clone()
            && self.dynamic.recovery.is_none()
            && self.dynamic.uncertain.is_none()
            && self.engine.pending_fills.is_empty()
        {
            self.dynamic_cycle(now, &config, true).await;
        }
    }

    async fn dynamic_cycle(&mut self, now: u64, config: &DynamicConfig, fills_only: bool) {
        if !self.dynamic_actions_ready() {
            return;
        }
        let Some(quote) = self
            .dynamic
            .quotes
            .back()
            .copied()
            .filter(|quote| now.saturating_sub(quote.time) <= MAX_BOOK_AGE_US && !self.stale)
        else {
            return;
        };
        let Some(info) = self.instrument_info.get(MARKET) else {
            return;
        };
        let Ok(scale) = self.cli.market_scale(181) else {
            return;
        };
        let (Some(min_quote), Ok(min_base)) = (
            info.min_notional.and_then(|x| Decimal::try_from(x).ok()),
            Decimal::try_from(info.min_lmt_size),
        ) else {
            return;
        };
        let market = MarketSize {
            price_decimals: scale.price_decimals,
            size_decimals: scale.size_decimals,
            min_quote,
            min_base,
            tick: Self::decimal_unit(scale.price_decimals),
        };
        if market.min_quote <= Decimal::ZERO || market.min_base <= Decimal::ZERO {
            return;
        }
        if let Some(recovery) = self.dynamic.recovery {
            self.dynamic_recover(recovery, now, quote, market).await;
            return;
        }

        // Manage inventory before refreshing empty slots or launching entries.
        for (slot, pair_id) in self.dynamic.slots.into_iter().enumerate() {
            let Some(pair_id) = pair_id else { continue };
            if fills_only && !self.needs_passive_exit(slot, pair_id, now, config, quote) {
                continue;
            }
            self.dynamic_manage(slot, pair_id, now, quote, market, config)
                .await;
            if self.dynamic.recovery.is_some() {
                return;
            }
        }
        if fills_only {
            return;
        }
        for (slot, pair_id) in self.dynamic.slots.into_iter().enumerate() {
            let Some(pair_id) = pair_id else { continue };
            let entry_side = if slot < 3 { Side::Bid } else { Side::Ask };
            let pair = &self.engine.pairs[&pair_id];
            if pair.leg(entry_side).filled.is_zero()
                && same_leg_reported(&self.engine, pair, entry_side)
                && now.saturating_sub(pair.created_at_us) >= config.entry_refresh_sec * SECOND_US
                && let Some(entry) = self.dynamic_order(pair_id, entry_side)
            {
                self.dynamic_cancel(&entry, Action::Refresh).await;
            }
        }
        if let Some((reference, natr)) = self.dynamic.candles.feature {
            self.dynamic_quote(now, quote, market, config, reference, natr)
                .await;
        }
    }

    fn needs_passive_exit(
        &self,
        slot: usize,
        pair_id: u64,
        now: u64,
        config: &DynamicConfig,
        quote: Quote,
    ) -> bool {
        let entry = if slot < 3 { Side::Bid } else { Side::Ask };
        let pair = &self.engine.pairs[&pair_id];
        let origin = pair.leg(entry);
        if origin.filled <= pair.leg(opposite(entry)).filled
            || self.dynamic_order(pair_id, opposite(entry)).is_some()
            || self.engine.dynamic_stops.contains_key(&pair_id)
            || now.saturating_sub(pair.created_at_us) >= config.executor_timeout_sec * SECOND_US
        {
            return false;
        }
        if !same_leg_reported(&self.engine, pair, entry)
            || !same_leg_reported(&self.engine, pair, opposite(entry))
        {
            return false;
        }
        let basis = origin.notional / origin.filled;
        let (touch, direction) = if entry == Side::Bid {
            (quote.bid, Decimal::ONE)
        } else {
            (quote.ask, -Decimal::ONE)
        };
        (touch / basis - Decimal::ONE) * direction
            > -Decimal::from(config.stop_loss_ticks) / Decimal::from(REFERENCE_PRICE)
    }

    async fn dynamic_manage(
        &mut self,
        slot: usize,
        pair_id: u64,
        now: u64,
        quote: Quote,
        market: MarketSize,
        config: &DynamicConfig,
    ) {
        let entry_side = if slot < 3 { Side::Bid } else { Side::Ask };
        let side = opposite(entry_side);
        let pair = self.engine.pairs[&pair_id].clone();
        let entry = self.dynamic_order(pair_id, entry_side);
        let exit = self.dynamic_order(pair_id, side);
        if !same_leg_reported(&self.engine, &pair, entry_side)
            || !same_leg_reported(&self.engine, &pair, side)
        {
            return;
        }
        let age = now.saturating_sub(pair.created_at_us);
        let size = pair
            .unmatched_exposure()
            .abs()
            .round_dp(market.size_decimals);
        let stored_stop = self.engine.dynamic_stops.get(&pair_id).copied();
        if size.is_zero() {
            if let Some(entry) = entry {
                if !pair.leg(entry_side).filled.is_zero() {
                    self.dynamic_cancel(&entry, Action::Cancel).await;
                }
            } else if let Some(exit) = exit {
                self.dynamic_cancel(&exit, Action::Cancel).await;
            } else {
                if stored_stop.is_some_and(|stop| stop != 0) {
                    let last_update = pair
                        .leg(side)
                        .attempts
                        .last()
                        .map_or(now, |id| self.engine.orders[id].updated_at_us);
                    self.dynamic.reopen[slot] = last_update.saturating_add(STOP_PAUSE_US);
                }
                self.dynamic.slots[slot] = None;
            }
            return;
        }
        let origin = pair.leg(entry_side);
        let basis = origin.notional / origin.filled;
        let direction = if entry_side == Side::Bid {
            Decimal::ONE
        } else {
            -Decimal::ONE
        };
        let touch = if side == Side::Ask {
            quote.bid
        } else {
            quote.ask
        };
        let stop_loss = (touch / basis - Decimal::ONE) * direction
            <= -Decimal::from(config.stop_loss_ticks) / Decimal::from(REFERENCE_PRICE);
        let timeout = age >= config.executor_timeout_sec * SECOND_US;
        let closing = stored_stop.is_some() || stop_loss || timeout;
        if closing {
            if stored_stop.is_none() {
                // Match the replay's timeout precedence and stop-loss-only cooldown.
                let stopped_at = if timeout { 0 } else { now };
                if let Err(error) = self.record(AccountEvent::DynamicStop {
                    pair_id,
                    retry_after_us: stopped_at,
                }) {
                    warn!(%error, pair_id, "dynamic exit intent journal failed");
                    return;
                }
            }
            for order in entry.iter().chain(exit.iter()) {
                self.dynamic_cancel(order, Action::Cancel).await;
            }
            if entry.is_some() || exit.is_some() {
                return;
            }
        }
        if let Some(exit) = exit {
            if !quantity_matches(exit.quantity - exit.reported_filled, size) {
                self.dynamic_cancel(&exit, Action::Cancel).await;
            }
            return;
        }
        let Some(price) = (match (closing, side) {
            (true, Side::Ask) => Some(touch - market.tick),
            (true, Side::Bid) => Some(touch + market.tick),
            (false, _) => market.strict_take_profit(origin, side, config.take_profit_ticks, quote),
        }) else {
            return;
        };
        if !market.valid(size, price) {
            if closing {
                self.dynamic_start_recovery(now, pair_id);
            }
            return;
        }
        if closing {
            let mut waiting_for_cross = false;
            for other in self
                .dynamic
                .slots
                .into_iter()
                .flatten()
                .filter(|other| *other != pair_id)
            {
                if let Some(order) = self.dynamic_order(other, opposite(side))
                    && crosses(side, price, order.limit_price)
                {
                    waiting_for_cross = true;
                    self.dynamic_cancel(&order, Action::Cancel).await;
                }
            }
            if waiting_for_cross {
                return;
            }
        }
        if !self.dynamic_admissible(side, price, size, config.max_inventory_q) {
            return;
        }
        self.dynamic_place(
            Placement {
                tag: None,
                pair_id,
                side,
                price,
                size,
                market: closing,
                reduce_only: false,
            },
            now,
        )
        .await;
    }

    fn dynamic_admissible(&self, side: Side, price: Decimal, size: Decimal, cap_q: u32) -> bool {
        let mut net = Decimal::ZERO;
        let mut pending = Decimal::ZERO;
        for pair_id in self.dynamic.slots.into_iter().flatten() {
            let pair = &self.engine.pairs[&pair_id];
            net += pair.unmatched_exposure();
            for limit_side in [Side::Bid, Side::Ask] {
                if let Some(order) = self.dynamic_order(pair_id, limit_side) {
                    if side == limit_side {
                        pending += order.quantity - order.reported_filled;
                    } else if crosses(side, price, order.limit_price) {
                        return false;
                    }
                }
            }
        }
        let cap = Decimal::new(i64::from(cap_q), 2);
        let exposure = if side == Side::Bid { net } else { -net };
        exposure + pending + size <= cap
    }

    fn has_dynamic_entry_at(&self, side: Side, price: Decimal) -> bool {
        let entry_slots = match side {
            Side::Bid => &self.dynamic.slots[..3],
            Side::Ask => &self.dynamic.slots[3..],
        };
        entry_slots.iter().flatten().any(|&pair_id| {
            self.dynamic_order(pair_id, side)
                .is_some_and(|order| order.limit_price == price)
        })
    }

    async fn dynamic_quote(
        &mut self,
        now: u64,
        quote: Quote,
        market: MarketSize,
        config: &DynamicConfig,
        reference: Decimal,
        natr: Decimal,
    ) {
        if !self.positions_reconcile()
            || !self.engine.pending_fills.is_empty()
            || self.dynamic.slots.into_iter().flatten().any(|id| {
                let pair = &self.engine.pairs[&id];
                !same_leg_reported(&self.engine, pair, Side::Bid)
                    || !same_leg_reported(&self.engine, pair, Side::Ask)
                    || self.engine.dynamic_stops.contains_key(&id)
            })
        {
            return;
        }
        for slot in 0..SLOT_COUNT {
            if self.dynamic.slots[slot].is_some() || now < self.dynamic.reopen[slot] {
                continue;
            }
            let spread = natr * config.natr_multipliers[slot % 3];
            let (side, price, safe) = if slot < 3 {
                let price =
                    Self::round_down(reference * (Decimal::ONE - spread), market.price_decimals);
                (Side::Bid, price, price < quote.bid_limit)
            } else {
                let price =
                    Self::round_up(reference * (Decimal::ONE + spread), market.price_decimals);
                (Side::Ask, price, price > quote.ask_limit)
            };
            if !safe || price <= Decimal::ZERO || self.has_dynamic_entry_at(side, price) {
                continue;
            }
            let size = Self::round_down(config.entry_notional / price, market.size_decimals);
            if market.valid(size, price)
                && self.dynamic_admissible(side, price, size, config.max_inventory_q)
            {
                self.dynamic_place(
                    Placement {
                        tag: Some(SLOT_BASE + slot as u32),
                        pair_id: 0,
                        side,
                        price,
                        size,
                        market: false,
                        reduce_only: false,
                    },
                    now,
                )
                .await;
            }
        }
    }

    fn dynamic_start_recovery(&mut self, now: u64, from_pair: u64) {
        let id = self.engine.next_pair_id();
        let quantity = Decimal::ONE
            + Decimal::new(
                i64::from(self.config.dynamic.as_ref().unwrap().max_inventory_q),
                2,
            );
        if let Err(error) = self.record(AccountEvent::PairCreated {
            id,
            instrument: MARKET.into(),
            quantity,
            spread_bps: RECOVERY,
            timestamp_us: now,
        }) {
            warn!(%error, "dynamic recovery intent journal failed");
            return;
        }
        self.dynamic.recovery = Some(id);
        warn!(
            from_pair,
            recovery_id = id,
            "sub-minimum exit; canceling strategy orders before reducing the reconciled net position"
        );
    }

    async fn dynamic_recover(&mut self, id: u64, now: u64, quote: Quote, market: MarketSize) {
        let mut resting = false;
        for pair in self.dynamic.slots.into_iter().flatten() {
            for order in self.active_attempts(pair) {
                resting = true;
                self.dynamic_cancel(&order, Action::Cancel).await;
            }
        }
        if resting
            || !self.active_attempts(id).is_empty()
            || !self.engine.reconciliation_complete()
            || !self.positions_reconcile()
        {
            return;
        }
        let position = self
            .observed_positions
            .get(MARKET)
            .copied()
            .unwrap_or_default()
            .round_dp(market.size_decimals);
        if position.is_zero() {
            if let Err(error) = self.record(AccountEvent::DynamicRecoveryComplete { pair_id: id }) {
                warn!(%error, id, "dynamic recovery completion journal failed");
                return;
            }
            self.dynamic.recovery = None;
            self.dynamic.slots = [None; SLOT_COUNT];
            self.dynamic.reopen = [now.saturating_add(STOP_PAUSE_US); SLOT_COUNT];
            info!(id, "dynamic residual recovery confirmed flat");
            return;
        }
        let (side, price) = if position > Decimal::ZERO {
            (Side::Ask, quote.bid - market.tick)
        } else {
            (Side::Bid, quote.ask + market.tick)
        };
        if price <= Decimal::ZERO {
            return;
        }
        // A valid submitted size can exceed dust because the venue caps a
        // reduce-only IOC at the reconciled position.
        let size = position.abs().max(Self::round_up(
            (market.min_quote / price).max(market.min_base),
            market.size_decimals,
        ));
        self.dynamic_place(
            Placement {
                tag: None,
                pair_id: id,
                side,
                price,
                size,
                market: true,
                reduce_only: true,
            },
            now,
        )
        .await;
    }
}

#[derive(Clone, Copy)]
struct MarketSize {
    price_decimals: u32,
    size_decimals: u32,
    min_quote: Decimal,
    min_base: Decimal,
    tick: Decimal,
}

impl MarketSize {
    fn valid(self, quantity: Decimal, price: Decimal) -> bool {
        quantity >= self.min_base && price > Decimal::ZERO && quantity * price >= self.min_quote
    }

    fn strict_take_profit(
        self,
        entry: &Leg,
        side: Side,
        ticks: u32,
        quote: Quote,
    ) -> Option<Decimal> {
        // Restore exchange precision before dividing. Feed-derived decimals can otherwise
        // move an exact integer target across the outward rounding boundary.
        let quantity = entry.filled.round_dp(self.size_decimals);
        let notional = entry
            .notional
            .round_dp(self.size_decimals + self.price_decimals);
        let entry_vwap = notional.checked_div(quantity)?;
        let distance = self.tick * Decimal::from(ticks);
        match side {
            Side::Ask => {
                let price = StockMm::round_up(entry_vwap + distance, self.price_decimals);
                (price > quote.bid).then_some(price)
            },
            Side::Bid => {
                let price = StockMm::round_down(entry_vwap - distance, self.price_decimals);
                (price < quote.ask).then_some(price)
            },
        }
    }
}

struct Placement {
    tag: Option<u32>,
    pair_id: u64,
    side: Side,
    price: Decimal,
    size: Decimal,
    market: bool,
    reduce_only: bool,
}

fn crosses(side: Side, price: Decimal, opposite_price: Decimal) -> bool {
    match side {
        Side::Bid => price >= opposite_price,
        Side::Ask => price <= opposite_price,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_take_profit_waits_or_posts_the_original_target() {
        let market = MarketSize {
            price_decimals: 0,
            size_decimals: 6,
            min_quote: Decimal::TEN,
            min_base: Decimal::new(2, 4),
            tick: Decimal::ONE,
        };
        let quote = |bid, ask| Quote {
            time: 0,
            bid: Decimal::from(bid),
            ask: Decimal::from(ask),
            bid_limit: Decimal::from(bid),
            ask_limit: Decimal::from(ask),
        };
        let entry = |price: Decimal, quantity: Decimal| Leg {
            filled: quantity,
            notional: price * quantity,
            ..Leg::default()
        };
        let qty = Decimal::new(761, 6);
        for (basis, side, bid, ask, expected) in [
            (26_301, Side::Ask, 26_302, 26_305, Some(26_303)),
            (26_301, Side::Ask, 26_303, 26_305, None),
            (26_299, Side::Bid, 26_294, 26_298, Some(26_297)),
            (26_299, Side::Bid, 26_294, 26_297, None),
        ] {
            assert_eq!(
                market.strict_take_profit(
                    &entry(Decimal::from(basis), qty),
                    side,
                    2,
                    quote(bid, ask)
                ),
                expected.map(Decimal::from)
            );
        }
        assert_eq!(
            market.strict_take_profit(
                &entry(Decimal::new(263_011, 1), qty),
                Side::Ask,
                2,
                quote(26_299, 26_301)
            ),
            Some(Decimal::from(26_304))
        );
        let captured_qty = "0.0007609999999999999577282583".parse().unwrap();
        assert_eq!(
            market.strict_take_profit(
                &entry(Decimal::from(26_262), captured_qty),
                Side::Ask,
                2,
                quote(26_260, 26_264)
            ),
            Some(Decimal::from(26_264))
        );
    }

    #[test]
    fn reserves_eight_requests_and_enforces_rolling_deadline() {
        let mut budget = RequestBudget::default();
        let now = Instant::now();
        for _ in 0..32 {
            assert!(budget.allows(now, 40, Action::Entry));
            budget.sent.push_back((now, Action::Entry));
        }
        assert!(!budget.allows(now, 40, Action::Entry));
        assert!(!budget.allows(now, 40, Action::Refresh));
        let later = now + Duration::from_secs(15);
        for _ in 0..8 {
            assert!(budget.allows(later, 40, Action::Cancel));
            budget.sent.push_back((later, Action::Cancel));
        }
        assert!(!budget.allows(now + Duration::from_secs(59), 40, Action::Exit));
        assert!(budget.allows(now + Duration::from_secs(60), 40, Action::Entry));
        assert_eq!(budget.sent.len(), 8);
    }

    #[test]
    fn candle_feature_matches_replay_fixture() {
        let bars = (0..50)
            .map(|bucket| {
                let close = (26_000 + (bucket % 11) * 3 + bucket * 2) as f64;
                Bar {
                    bucket,
                    close,
                    high: close + 5.0,
                    low: close - 3.0,
                }
            })
            .collect();
        let (reference, natr) = candle_feature(&bars).unwrap();
        assert!((reference - Decimal::new(26_112_806_901_130, 9)).abs() < Decimal::new(1, 8));
        assert!((natr - Decimal::new(452_217_318_460_528, 18)).abs() < Decimal::new(1, 15));
    }

    #[test]
    fn candle_boundary_uses_fills_and_carries_only_empty_bars() {
        let mut candles = Candles::default();
        candles.trade(100, 31, 26_100.0);
        candles.trade(100, 32, 26_102.0);
        candles.advance(102);
        candles.trade(102, 33, 26_090.0);
        candles.trade(102, 33, 26_200.0);
        candles.advance(103);
        assert_eq!(candles.closed[0].high, 26_102.0);
        assert_eq!(candles.closed[1].high, 26_102.0);
        assert_eq!(candles.closed[2].high, 26_090.0);
    }

    #[test]
    fn pending_cancel_keeps_order_active_until_terminal() {
        let folder = tempfile::tempdir().unwrap();
        let mut config: Config =
            toml::from_str(include_str!("../../../us100_dynamic_40.toml.example")).unwrap();
        config.journal_path = folder.path().join("account.jsonl").to_string_lossy().into();
        let mut mm = StockMm::new(config).unwrap();
        let size = Decimal::new(8, 4);
        mm.record(AccountEvent::PairCreated {
            id: 1,
            instrument: MARKET.into(),
            quantity: size,
            spread_bps: SLOT_BASE,
            timestamp_us: 1,
        })
        .unwrap();
        mm.record(AccountEvent::OrderPlanned(OrderAttempt {
            pair_id: 1,
            client_id: 1,
            side: Side::Bid,
            quantity: size,
            limit_price: Decimal::from(26_100),
            exchange_id: None,
            phase: OrderPhase::Planned,
            updated_at_us: 1,
            reported_filled: Decimal::ZERO,
        }))
        .unwrap();
        mm.dynamic.slots[0] = Some(1);
        mm.dynamic.pending_cancels.insert(1, Instant::now());
        mm.record(AccountEvent::OrderUpdated {
            client_id: 1,
            exchange_id: "10".into(),
            phase: OrderPhase::Live,
            cumulative_filled: Decimal::ZERO,
            timestamp_us: 2,
        })
        .unwrap();
        mm.dynamic_order_seen(1, false);
        let price = Decimal::from(26_100);
        assert!(mm.dynamic_order(1, Side::Bid).is_some());
        assert!(mm.has_dynamic_entry_at(Side::Bid, price));
        assert!(!mm.has_dynamic_entry_at(Side::Bid, price - Decimal::ONE));
        assert!(!mm.has_dynamic_entry_at(Side::Ask, price));
        assert!(mm.dynamic.pending_cancels.contains_key(&1));
        mm.record(AccountEvent::OrderUpdated {
            client_id: 1,
            exchange_id: "10".into(),
            phase: OrderPhase::Canceled,
            cumulative_filled: Decimal::ZERO,
            timestamp_us: 3,
        })
        .unwrap();
        mm.dynamic_order_seen(1, false);
        assert!(mm.dynamic_order(1, Side::Bid).is_none());
        assert!(!mm.has_dynamic_entry_at(Side::Bid, price));
        assert!(mm.dynamic.pending_cancels.is_empty());
    }

    #[test]
    fn fill_trigger_requires_matched_reports_and_respects_stop_timeout_and_existing_exit() {
        let folder = tempfile::tempdir().unwrap();
        let mut cfg: Config =
            toml::from_str(include_str!("../../../us100_dynamic_40.toml.example")).unwrap();
        cfg.journal_path = folder.path().join("account.jsonl").to_string_lossy().into();
        let mut mm = StockMm::new(cfg).unwrap();
        let c = mm.config.dynamic.clone().unwrap();
        let size = Decimal::new(8, 4);
        let q = Quote {
            time: 2,
            bid: Decimal::from(26100),
            ask: Decimal::from(26102),
            bid_limit: Decimal::from(26100),
            ask_limit: Decimal::from(26102),
        };
        let plan = OrderAttempt {
            pair_id: 1,
            client_id: 1,
            side: Side::Bid,
            quantity: size,
            limit_price: q.bid,
            exchange_id: None,
            phase: OrderPhase::Planned,
            updated_at_us: 1,
            reported_filled: Decimal::ZERO,
        };
        mm.record(AccountEvent::PairCreated {
            id: 1,
            instrument: MARKET.into(),
            quantity: size,
            spread_bps: SLOT_BASE,
            timestamp_us: 1,
        })
        .unwrap();
        mm.record(AccountEvent::OrderPlanned(plan.clone())).unwrap();
        mm.record(AccountEvent::Fill(super::super::state::Fill {
            instrument: MARKET.into(),
            execution_id: "test".into(),
            exchange_order_id: "10".into(),
            client_id: Some(1),
            side: Side::Bid,
            quantity: size,
            price: q.bid,
            fee_quote: Decimal::ZERO,
            fee_raw: 0,
            timestamp_us: 2,
        }))
        .unwrap();
        assert!(!mm.needs_passive_exit(0, 1, 2, &c, q));
        mm.record(AccountEvent::OrderUpdated {
            client_id: 1,
            exchange_id: "10".into(),
            phase: OrderPhase::Filled,
            cumulative_filled: size,
            timestamp_us: 3,
        })
        .unwrap();
        assert!(mm.needs_passive_exit(0, 1, 3, &c, q));
        assert!(!mm.needs_passive_exit(0, 1, 1 + c.executor_timeout_sec * SECOND_US, &c, q));
        assert!(!mm.needs_passive_exit(
            0,
            1,
            3,
            &c,
            Quote {
                bid: Decimal::from(26000),
                ..q
            }
        ));
        mm.record(AccountEvent::OrderPlanned(OrderAttempt {
            client_id: 2,
            side: Side::Ask,
            limit_price: q.ask,
            ..plan
        }))
        .unwrap();
        assert!(!mm.needs_passive_exit(0, 1, 4, &c, q));
        let replayed = mm.journal.replay().unwrap();
        assert_eq!(replayed, mm.engine);
        let restored = DynamicState::restore(&replayed, true).unwrap();
        assert_eq!(restored.slots[0], Some(1));
        assert!(restored.restart_at.is_some());
    }
}
