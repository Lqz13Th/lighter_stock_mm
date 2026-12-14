use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
};

use extrema_infra::{arch::market_assets::api_data::utils_data::InstrumentInfo, prelude::*};
use perp_dex::prelude::*;
use serde::{Deserialize, Serialize};

use super::{
    dynamic::{DynamicConfig, DynamicState},
    persistence::Journal,
    state::Engine,
};
use extrema_infra::arch::market_assets::api_general::{
    CancelOrderParams, OrderParams, get_micros_timestamp,
};
use rust_decimal::Decimal;
use tracing::{info, warn};

use super::state::{AccountEvent, Fill, OrderAttempt, OrderPhase, Side};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct Config {
    pub instruments: Vec<String>,
    #[serde(default = "default_quote_spreads_ticks", alias = "quote_spreads_bps")]
    pub quote_spreads_ticks: Vec<u32>,
    pub private_streams: bool,
    pub live_order_submission: bool,
    pub journal_path: String,
    pub health_interval_sec: u64,
    pub reconcile_interval_sec: u64,
    pub run_seconds: u64,
    pub dynamic: Option<DynamicConfig>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            instruments: vec!["@110".into()],
            quote_spreads_ticks: vec![2, 6, 10],
            private_streams: false,
            live_order_submission: false,
            journal_path: "data/account.jsonl".into(),
            health_interval_sec: 5,
            reconcile_interval_sec: 30,
            run_seconds: 0,
            dynamic: None,
        }
    }
}

#[derive(Clone)]
pub struct StockMm {
    pub config: Config,
    pub engine: Engine,
    pub journal: Journal,
    pub command_registry: std::sync::Arc<CommandRegistry>,
    pub cli: LighterCli,
    pub stale: bool,
    pub keepalive: HashMap<u64, WsKeepalive>,
    pub metadata_ready: bool,
    pub private_ready: bool,
    pub zero_fee_ready: bool,
    pub observed_positions: BTreeMap<String, rust_decimal::Decimal>,
    pub instrument_info: BTreeMap<String, InstrumentInfo>,
    pub layers: BTreeMap<u32, QuoteLayerState>,
    pub round_closing: bool,
    pub round_pause_until_us: Option<u64>,
    pub quote_retry_after_us: Option<u64>,
    pub(super) dynamic: DynamicState,
}

#[derive(Debug, Clone)]
pub struct QuoteLayerState {
    pub pair_id: u64,
    pub spread_bps: u32,
    pub expires_at_us: u64,
    pub closing: bool,
    pub cancel_submitted: bool,
}

fn default_quote_spreads_ticks() -> Vec<u32> {
    vec![2, 4]
}

impl StockMm {
    pub fn new(config: Config) -> Result<Self, String> {
        if let Some(dynamic) = &config.dynamic {
            dynamic.validate(&config)?;
        }
        let mut journal = Journal::open(&config.journal_path).map_err(|e| e.to_string())?;
        let engine = journal.replay()?;
        let dynamic = DynamicState::restore(&engine, config.dynamic.is_some())?;
        Ok(Self {
            config,
            engine,
            journal,
            command_registry: std::sync::Arc::new(CommandRegistry::default()),
            cli: LighterCli::default(),
            stale: true,
            keepalive: [10, 11, 12, 13, 14]
                .into_iter()
                .map(|id| (id, lighter_keepalive()))
                .collect(),
            metadata_ready: false,
            private_ready: false,
            zero_fee_ready: false,
            observed_positions: BTreeMap::new(),
            instrument_info: BTreeMap::new(),
            layers: BTreeMap::new(),
            round_closing: false,
            round_pause_until_us: None,
            quote_retry_after_us: None,
            dynamic,
        })
    }

    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, String> {
        let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
        let cfg: Config = toml::from_str(&text).map_err(|e| e.to_string())?;
        Self::new(cfg)
    }

    pub fn record(&mut self, event: super::state::AccountEvent) -> Result<(), String> {
        let mut candidate = self.engine.clone();
        candidate.apply(&event)?;
        // WS snapshots and REST reconciliation intentionally repeat events.
        // Do not grow the journal when the normalized state did not change.
        if candidate == self.engine {
            return Ok(());
        }
        self.journal.append(&event)?;
        self.engine = candidate;
        Ok(())
    }

    /// Persist a new logical pair and return its stable ID.
    pub fn create_pair(
        &mut self,
        instrument: &str,
        quantity: rust_decimal::Decimal,
        spread_bps: u32,
        timestamp_us: u64,
    ) -> Result<u64, String> {
        if !self
            .config
            .instruments
            .iter()
            .any(|configured| configured == instrument)
        {
            return Err("instrument is not configured".into());
        }
        if !self.strategy_ready() {
            return Err("market/account state is not reconciled".into());
        }
        let id = self.engine.next_pair_id();
        self.record(super::state::AccountEvent::PairCreated {
            id,
            instrument: instrument.to_owned(),
            quantity,
            spread_bps,
            timestamp_us,
        })?;
        Ok(id)
    }

    /// Journal the order intent first; the caller may submit it only afterward.
    pub fn plan_order(
        &mut self,
        pair_id: u64,
        side: super::state::Side,
        quantity: rust_decimal::Decimal,
        price: rust_decimal::Decimal,
        timestamp_us: u64,
    ) -> Result<u64, String> {
        if !self.strategy_ready() {
            return Err("market/account state is not reconciled".into());
        }
        let client_id = self.engine.next_client_order_id();
        self.record(super::state::AccountEvent::OrderPlanned(
            super::state::OrderAttempt {
                client_id,
                pair_id,
                side,
                quantity,
                limit_price: price,
                exchange_id: None,
                phase: super::state::OrderPhase::Planned,
                updated_at_us: timestamp_us,
                reported_filled: rust_decimal::Decimal::ZERO,
            },
        ))?;
        Ok(client_id)
    }

    pub fn rebuild_quote_layers(&mut self, timeout_us: u64, _now_us: u64) {
        self.layers.clear();
        for pair in self.engine.pairs.values() {
            if pair.spread_bps == 0 || pair.complete() {
                continue;
            }
            self.layers.insert(
                pair.spread_bps,
                QuoteLayerState {
                    pair_id: pair.id,
                    spread_bps: pair.spread_bps,
                    expires_at_us: pair.created_at_us.saturating_add(timeout_us),
                    closing: false,
                    cancel_submitted: false,
                },
            );
        }
    }
}

impl StockMm {
    pub(crate) const PAIR_TIMEOUT_US: u64 = 15 * 60 * 1_000_000;
    pub(crate) const MIN_QUOTE_NOTIONAL: Decimal = Decimal::from_parts(10, 0, 0, false, 0);

    pub(crate) fn decimal_unit(decimals: u32) -> Decimal {
        Decimal::new(1, decimals)
    }

    pub(crate) fn round_down(value: Decimal, decimals: u32) -> Decimal {
        let unit = Self::decimal_unit(decimals);
        (value / unit).floor() * unit
    }

    pub(crate) fn round_up(value: Decimal, decimals: u32) -> Decimal {
        let unit = Self::decimal_unit(decimals);
        (value / unit).ceil() * unit
    }

    pub(crate) fn quote_prices(
        best_bid: Decimal,
        best_ask: Decimal,
        spread_ticks: u32,
        price_decimals: u32,
    ) -> Option<(Decimal, Decimal)> {
        if best_bid <= Decimal::ZERO || best_ask <= best_bid {
            return None;
        }
        let unit = Self::decimal_unit(price_decimals);
        let mid = (best_bid + best_ask) / Decimal::from(2);
        let half_spread = unit * Decimal::from(spread_ticks) / Decimal::from(2);
        let bid = Self::round_down(mid - half_spread, price_decimals);
        let ask = Self::round_up(mid + half_spread, price_decimals);
        (bid > Decimal::ZERO && ask > bid).then_some((bid, ask))
    }

    pub(crate) fn quote_quantity(
        &self,
        instrument: &str,
        price: Decimal,
        size_decimals: u32,
    ) -> Option<Decimal> {
        let info = self.instrument_info.get(instrument)?;
        let min_size = Decimal::try_from(info.min_lmt_size).ok()?;
        let from_notional = Self::MIN_QUOTE_NOTIONAL / price;
        Some(Self::round_up(from_notional.max(min_size), size_decimals))
    }

    pub(crate) fn active_attempts(&self, pair_id: u64) -> Vec<OrderAttempt> {
        let Some(pair) = self.engine.pairs.get(&pair_id) else {
            return Vec::new();
        };
        pair.bid
            .attempts
            .iter()
            .chain(&pair.ask.attempts)
            .filter_map(|id| self.engine.orders.get(id))
            .filter(|order| !order.phase.terminal())
            .cloned()
            .collect()
    }

    pub(crate) async fn quote_missing_layers(&mut self) {
        let now = get_micros_timestamp();
        if !self.config.live_order_submission
            || !self.config.private_streams
            || !self.strategy_ready()
            || self.round_closing
            || self.round_pause_until_us.is_some_and(|until| now < until)
            || self.quote_retry_after_us.is_some_and(|until| now < until)
        {
            return;
        }
        let instruments = self.config.instruments.clone();
        let spreads = self.config.quote_spreads_ticks.clone();
        for instrument in instruments {
            let Some(book) = self.engine.books.get(&instrument) else {
                continue;
            };
            let (Some(best_bid), Some(best_ask)) = (book.best_bid(), book.best_ask()) else {
                continue;
            };
            let Some(scale) = self
                .cli
                .market_scale(cli_to_lighter_market_id(&instrument).unwrap_or_default())
                .ok()
            else {
                continue;
            };
            if !self.instrument_info.contains_key(&instrument) {
                continue;
            }
            let Some(quantity) = self.quote_quantity(&instrument, best_bid, scale.size_decimals)
            else {
                continue;
            };
            for spread_ticks in spreads.iter().copied() {
                if self.layers.contains_key(&spread_ticks) {
                    continue;
                }
                let Some((bid, ask)) =
                    Self::quote_prices(best_bid, best_ask, spread_ticks, scale.price_decimals)
                else {
                    continue;
                };
                let Ok(pair_id) = self.create_pair(&instrument, quantity, spread_ticks, now) else {
                    continue;
                };
                let Ok(bid_client_id) = self.plan_order(pair_id, Side::Bid, quantity, bid, now)
                else {
                    continue;
                };
                let Ok(ask_client_id) = self.plan_order(pair_id, Side::Ask, quantity, ask, now)
                else {
                    continue;
                };
                let params = vec![
                    OrderParams {
                        inst: instrument.clone(),
                        side: OrderSide::BUY,
                        size: quantity.to_string(),
                        order_type: OrderType::PostOnly,
                        price: Some(bid.to_string()),
                        reduce_only: Some(false),
                        client_order_id: Some(bid_client_id.to_string()),
                        ..Default::default()
                    },
                    OrderParams {
                        inst: instrument.clone(),
                        side: OrderSide::SELL,
                        size: quantity.to_string(),
                        order_type: OrderType::PostOnly,
                        price: Some(ask.to_string()),
                        reduce_only: Some(false),
                        client_order_id: Some(ask_client_id.to_string()),
                        ..Default::default()
                    },
                ];
                match self.cli.place_orders(params).await {
                    Ok(_) => {
                        self.layers.insert(
                            spread_ticks,
                            QuoteLayerState {
                                pair_id,
                                spread_bps: spread_ticks,
                                expires_at_us: now.saturating_add(Self::PAIR_TIMEOUT_US),
                                closing: false,
                                cancel_submitted: false,
                            },
                        );
                        info!(pair_id, spread_ticks, bid = %bid, ask = %ask, quantity = %quantity, "three-layer pair quoted");
                    },
                    Err(error) => {
                        for client_id in [bid_client_id, ask_client_id] {
                            let _ = self.record(AccountEvent::OrderUpdated {
                                client_id,
                                exchange_id: format!("submission-rejected-{client_id}"),
                                phase: OrderPhase::Rejected,
                                cumulative_filled: Decimal::ZERO,
                                timestamp_us: now,
                            });
                        }
                        warn!(
                            ?error,
                            pair_id, spread_ticks, "pair quote submission failed"
                        );
                        self.quote_retry_after_us = Some(now.saturating_add(60 * 1_000_000));
                        return;
                    },
                }
            }
        }
    }

    pub(crate) async fn finish_completed_layers(&mut self) {
        if self.round_closing || self.layers.is_empty() {
            return;
        }
        let configured = self.config.quote_spreads_ticks.len();
        let complete_round = configured > 0
            && self.layers.len() == configured
            && self.layers.values().all(|layer| {
                self.engine.pairs.get(&layer.pair_id).is_some_and(|pair| {
                    pair.complete() && self.active_attempts(layer.pair_id).is_empty()
                })
            });
        if complete_round {
            self.layers.clear();
            info!(spreads = ?self.config.quote_spreads_ticks, "all pairs completed; starting a new round");
        }
    }

    /// A post-only leg can be canceled by the exchange when the book moves
    /// across its price immediately after submission. Treat that as a failed
    /// round instead of leaving the sibling order exposed by itself.
    pub(crate) async fn recover_canceled_round(&mut self) {
        if !self.config.live_order_submission
            || self.round_closing
            || (self.config.private_streams && !self.private_ready)
        {
            return;
        }
        // Runtime quote layers are not persisted. Restore any incomplete
        // canceled pair from the journal before deciding whether recovery is
        // needed, so a restart cannot bypass an existing naked position.
        let now = get_micros_timestamp();
        let recovery_pairs = self
            .engine
            .pairs
            .values()
            .filter(|pair| self.engine.pair_requires_recovery(pair.id))
            .map(|pair| (pair.id, pair.spread_bps))
            .collect::<Vec<_>>();
        for (pair_id, spread_ticks) in recovery_pairs {
            self.layers.entry(spread_ticks).or_insert(QuoteLayerState {
                pair_id,
                spread_bps: spread_ticks,
                expires_at_us: now,
                closing: false,
                cancel_submitted: false,
            });
        }
        if self.layers.is_empty() {
            return;
        }
        // A pair whose orders were both rejected/canceled without any fill is
        // already flat. Remove it so the spread can be quoted again instead
        // of repeatedly entering round recovery forever.
        let flat_failed_spreads = self
            .layers
            .iter()
            .filter_map(|(spread_ticks, layer)| {
                let pair = self.engine.pairs.get(&layer.pair_id)?;
                (self.active_attempts(layer.pair_id).is_empty()
                    && pair.unmatched_exposure() == Decimal::ZERO
                    && self.engine.pair_requires_recovery(layer.pair_id))
                .then_some(*spread_ticks)
            })
            .collect::<Vec<_>>();
        for spread_ticks in flat_failed_spreads {
            self.layers.remove(&spread_ticks);
        }
        if self.layers.is_empty() {
            return;
        }
        let Some(pair_id) = self.layers.values().find_map(|layer| {
            self.engine
                .pair_requires_recovery(layer.pair_id)
                .then_some(layer.pair_id)
        }) else {
            return;
        };

        self.round_closing = true;
        for layer in self.layers.values_mut() {
            layer.closing = true;
            layer.cancel_submitted = false;
        }
        warn!(pair_id, "quote leg canceled; recovering the round");
        self.manage_quote_timeouts().await;
    }

    pub(crate) async fn manage_quote_timeouts(&mut self) {
        if !self.config.live_order_submission
            || (self.config.private_streams && !self.private_ready)
        {
            return;
        }
        let now = get_micros_timestamp();
        if let Some(until) = self.round_pause_until_us {
            if now < until {
                return;
            }
            self.round_pause_until_us = None;
            info!("one-minute timeout pause complete; starting a new round");
        }

        if !self.round_closing {
            let timed_out = self.layers.values().any(|layer| now >= layer.expires_at_us);
            if !timed_out {
                return;
            }
            self.round_closing = true;
            for layer in self.layers.values_mut() {
                layer.closing = true;
                layer.cancel_submitted = false;
            }
            warn!("round timed out; canceling orders and closing exposure");
        }

        let cancel_pair_ids = self
            .layers
            .values()
            .filter(|layer| !layer.cancel_submitted)
            .map(|layer| layer.pair_id)
            .collect::<Vec<_>>();
        let mut cancels = Vec::new();
        for pair_id in cancel_pair_ids {
            let pair = self.engine.pairs.get(&pair_id).cloned();
            let Some(pair) = pair else { continue };
            cancels.extend(self.active_attempts(pair_id).into_iter().map(|order| {
                CancelOrderParams {
                    inst: pair.instrument.clone(),
                    order_id: order.exchange_id,
                    cli_order_id: Some(order.client_id.to_string()),
                }
            }));
        }
        if !cancels.is_empty() {
            if let Err(error) = self.cli.cancel_orders(cancels).await {
                warn!(?error, "timeout round cancellation failed");
                return;
            }
        }
        for layer in self.layers.values_mut() {
            layer.cancel_submitted = true;
        }

        let pair_ids = self
            .layers
            .values()
            .map(|layer| layer.pair_id)
            .collect::<Vec<_>>();
        for pair_id in pair_ids.iter().copied() {
            self.try_submit_close(pair_id).await;
        }
        let flat = pair_ids.iter().all(|pair_id| {
            self.active_attempts(*pair_id).is_empty()
                && self
                    .engine
                    .pairs
                    .get(pair_id)
                    .is_some_and(|pair| pair.unmatched_exposure() == Decimal::ZERO)
        });
        if flat {
            self.layers.clear();
            self.round_closing = false;
            self.round_pause_until_us = Some(now.saturating_add(60 * 1_000_000));
            info!("timeout round is flat; pausing before re-quote");
        }
    }

    pub(crate) async fn try_submit_close(&mut self, pair_id: u64) {
        let Some(pair) = self.engine.pairs.get(&pair_id).cloned() else {
            return;
        };
        if !self.active_attempts(pair_id).is_empty() {
            return;
        }
        let exposure = pair.unmatched_exposure();
        if exposure == Decimal::ZERO {
            return;
        }
        let Some(book) = self.engine.books.get(&pair.instrument) else {
            return;
        };
        let Some(scale) = self
            .cli
            .market_scale(cli_to_lighter_market_id(&pair.instrument).unwrap_or_default())
            .ok()
        else {
            return;
        };
        let (side, price, quantity) = if exposure > Decimal::ZERO {
            (Side::Ask, book.best_bid(), exposure)
        } else {
            (Side::Bid, book.best_ask(), -exposure)
        };
        let Some(price) = price else { return };
        // Fills arrive as floating-point wire values. Normalize the close size
        // to the market's supported precision before signing the transaction.
        // A wire value can be a tiny bit above its exact lot (for example
        // 0.000377000000000000002...). Rounding upward would turn that into
        // the next lot and make the pair ledger reject the close as an
        // overfill, so use decimal rounding at the market precision.
        let quantity = quantity.round_dp(scale.size_decimals);
        if quantity <= Decimal::ZERO {
            warn!(pair_id, exposure = %exposure, "timeout close exposure is below market size precision");
            return;
        }
        let now = get_micros_timestamp();
        let client_id = self.engine.next_client_order_id();
        if let Err(error) = self.record(AccountEvent::OrderPlanned(OrderAttempt {
            client_id,
            pair_id,
            side,
            quantity,
            limit_price: price,
            exchange_id: None,
            phase: OrderPhase::Planned,
            updated_at_us: now,
            reported_filled: Decimal::ZERO,
        })) {
            warn!(?error, pair_id, "timeout close order journaling failed");
            return;
        }
        let params = OrderParams {
            inst: pair.instrument,
            side: if side == Side::Bid {
                OrderSide::BUY
            } else {
                OrderSide::SELL
            },
            size: quantity.to_string(),
            order_type: OrderType::Market,
            // Lighter requires a worst-price field even for IOC market orders.
            // Use the currently executable BBO selected above: best bid when
            // selling a long exposure, best ask when buying back a short.
            price: Some(price.to_string()),
            reduce_only: Some(true),
            time_in_force: None,
            client_order_id: Some(client_id.to_string()),
            ..Default::default()
        };
        if let Err(error) = self.cli.place_order(params).await {
            let _ = self.record(AccountEvent::OrderUpdated {
                client_id,
                exchange_id: format!("submission-rejected-{client_id}"),
                phase: OrderPhase::Rejected,
                cumulative_filled: Decimal::ZERO,
                timestamp_us: now,
            });
            warn!(
                ?error,
                pair_id, client_id, "reduce-only close submission failed"
            );
        } else {
            info!(pair_id, client_id, quantity = %quantity, price = %price, "reduce-only close submitted");
        }
    }

    pub(crate) async fn keepalive_frame(&mut self, task_id: u64) {
        let channel = match task_id {
            10 => WsChannel::Lob(None),
            11 => WsChannel::AccountOrders,
            12 => WsChannel::AccountPositions,
            13 => WsChannel::Other(LIGHTER_WS_ACCOUNT_TRADES.into()),
            _ => return,
        };
        let Some(handle) = self.command_registry.find_ws_handle(&channel, task_id) else {
            return;
        };
        if let Some(keepalive) = self.keepalive.get_mut(&task_id) {
            if let Err(error) = keepalive.on_frame(&handle).await {
                warn!(task_id, ?error, "Lighter websocket keepalive failed");
            }
        }
    }

    pub fn strategy_ready(&self) -> bool {
        self.metadata_ready
            && self.config.instruments.iter().all(|inst| {
                self.engine
                    .books
                    .get(inst)
                    .is_some_and(|book| book.initialized && !book.stale)
            })
            && (!self.config.private_streams
                || (self.private_ready
                    && self.zero_fee_ready
                    && self.engine.reconciliation_complete()))
            && !self.stale
    }

    pub(crate) async fn reconcile_private_state(&mut self) {
        self.check_zero_fee_tier().await;
        let instruments = self.config.instruments.clone();
        let mut positions = std::collections::BTreeMap::new();
        let mut okay = self.reconcile_dynamic_orders().await;
        for inst in &instruments {
            match self.cli.get_open_orders(inst, None).await {
                Ok(open) => {
                    for order in open {
                        let Some(client_id) = order
                            .cli_order_id
                            .as_deref()
                            .and_then(|v| v.parse::<u64>().ok())
                        else {
                            okay = false;
                            warn!(inst, order_id = %order.order_id, "open order has invalid client ID");
                            continue;
                        };
                        if !self.engine.orders.contains_key(&client_id) {
                            okay = false;
                            warn!(
                                inst,
                                client_id,
                                "untracked open order found; manual reconciliation required"
                            );
                            continue;
                        }
                        let phase = if order.executed_size > 0.0 {
                            OrderPhase::Partial
                        } else {
                            OrderPhase::Live
                        };
                        let event = AccountEvent::OrderUpdated {
                            client_id,
                            exchange_id: order.order_id,
                            phase,
                            cumulative_filled: decimal(order.executed_size),
                            timestamp_us: order.update_time,
                        };
                        if let Err(error) = self.record(event) {
                            okay = false;
                            warn!(?error, client_id, "open order reconciliation failed");
                        }
                    }
                },
                Err(error) => {
                    okay = false;
                    warn!(inst, ?error, "open-order reconciliation failed");
                },
            }
            match self.cli.get_fills(Some(inst), Some(100)).await {
                Ok(fills) => {
                    for fill in fills {
                        let Some(client_id) = fill
                            .cli_order_id
                            .as_deref()
                            .and_then(|v| v.parse::<u64>().ok())
                        else {
                            continue;
                        };
                        let Some(order) = self.engine.orders.get(&client_id) else {
                            continue;
                        };
                        // Once the exchange order identity is known, it is the
                        // authoritative key. The order update can arrive after
                        // the trade timestamp, so comparing the fill timestamp
                        // with `updated_at_us` would discard a real partial fill
                        // and leave a naked position unrecoverable.
                        if order
                            .exchange_id
                            .as_deref()
                            .is_some_and(|known| known != fill.order_id)
                        {
                            continue;
                        }
                        // Before the exchange acknowledges an order identity,
                        // retain the timestamp guard to avoid replaying a stale
                        // fill against a reused local client ID after a journal
                        // reset.
                        if order.exchange_id.is_none() && fill.timestamp < order.updated_at_us {
                            continue;
                        }
                        let side = if fill.side == OrderSide::BUY {
                            Side::Bid
                        } else {
                            Side::Ask
                        };
                        let event = AccountEvent::Fill(Fill {
                            instrument: fill.inst,
                            execution_id: fill.trade_id.to_string(),
                            exchange_order_id: fill.order_id,
                            client_id: fill.cli_order_id.and_then(|v| v.parse().ok()),
                            side,
                            quantity: decimal(fill.size),
                            price: decimal(fill.price),
                            fee_quote: Decimal::ZERO,
                            fee_raw: fill.fee_raw,
                            timestamp_us: fill.timestamp,
                        });
                        if let Err(error) = self.record(event) {
                            okay = false;
                            warn!(?error, "REST fill reconciliation failed");
                        }
                    }
                },
                Err(error) => {
                    okay = false;
                    warn!(inst, ?error, "recent fill reconciliation failed");
                },
            }
        }
        match self.cli.get_positions(Some(&instruments)).await {
            Ok(values) => {
                for position in values {
                    positions.insert(position.inst, decimal(position.size));
                }
                self.observed_positions = positions;
                if self.engine.pairs.is_empty() && self.engine.baseline_positions.is_empty() {
                    for inst in &instruments {
                        let size = self
                            .observed_positions
                            .get(inst)
                            .copied()
                            .unwrap_or(Decimal::ZERO);
                        if let Err(error) = self.record(AccountEvent::BaselinePosition {
                            instrument: inst.clone(), size,
                            timestamp_us: extrema_infra::arch::market_assets::api_general::get_micros_timestamp(),
                        }) { okay = false; warn!(?error, inst, "baseline position journaling failed"); }
                    }
                }
            },
            Err(error) => {
                okay = false;
                warn!(?error, "position reconciliation failed");
            },
        }
        self.private_ready = okay
            && self.zero_fee_ready
            && self.positions_reconcile()
            && (self.config.dynamic.is_none()
                || self
                    .engine
                    .baseline_positions
                    .values()
                    .all(|size| size.is_zero()))
            && self.engine.reconciliation_complete();
        self.stale = !self.private_ready;
        if !self.private_ready {
            warn!("account state does not reconcile to journal; fail-closed");
        } else {
            info!(
                positions = self.observed_positions.len(),
                orders = self.engine.orders.len(),
                fills = self.engine.fills.len(),
                "private state reconciled"
            );
        }
    }

    pub(crate) async fn check_zero_fee_tier(&mut self) {
        match self.cli.get_account_limits().await {
            Ok(limits) => {
                self.zero_fee_ready = limits.current_maker_fee_tick == 0
                    && limits.current_taker_fee_tick == 0
                    && (self.config.dynamic.is_none()
                        || limits.user_tier.eq_ignore_ascii_case("standard"));
                if self.zero_fee_ready {
                    info!(tier = %limits.user_tier, "Lighter account reports zero maker and taker fees");
                } else {
                    self.stale = true;
                    warn!(tier = %limits.user_tier, maker_fee_tick = limits.current_maker_fee_tick, taker_fee_tick = limits.current_taker_fee_tick, "nonzero Lighter fee tier; fail-closed");
                }
            },
            Err(error) => {
                self.zero_fee_ready = false;
                self.stale = true;
                warn!(?error, "could not verify Lighter fee tier; fail-closed");
            },
        }
    }

    pub(crate) fn positions_reconcile(&self) -> bool {
        self.config.instruments.iter().all(|inst| {
            let baseline = self
                .engine
                .baseline_positions
                .get(inst)
                .copied()
                .unwrap_or(Decimal::ZERO);
            let strategy_delta: Decimal = self
                .engine
                .pairs
                .values()
                .filter(|p| &p.instrument == inst)
                .map(|p| p.unmatched_exposure())
                .sum();
            let observed = self
                .observed_positions
                .get(inst)
                .copied()
                .unwrap_or(Decimal::ZERO);
            (observed - baseline - strategy_delta).abs() <= Decimal::new(1, 8)
        })
    }
}

pub(crate) fn decimal(value: f64) -> rust_decimal::Decimal {
    rust_decimal::Decimal::from_f64_retain(value).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arch::stock_mm_module::state::AccountEvent;
    use rust_decimal::Decimal;

    #[test]
    fn duplicate_account_events_are_not_replayed_to_journal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("account.jsonl");
        let mut mm = StockMm::new(Config {
            journal_path: path.to_string_lossy().into_owned(),
            ..Config::default()
        })
        .unwrap();
        let event = AccountEvent::BaselinePosition {
            instrument: "@181".into(),
            size: Decimal::ZERO,
            timestamp_us: 1,
        };
        mm.record(event.clone()).unwrap();
        mm.record(event).unwrap();
        let lines = std::fs::read_to_string(path).unwrap();
        assert_eq!(lines.lines().count(), 1);
    }
    #[test]
    fn tick_spreads_are_symmetric_around_mid() {
        let best_bid = Decimal::from(99);
        let best_ask = Decimal::from(101);
        assert_eq!(
            StockMm::quote_prices(best_bid, best_ask, 2, 0),
            Some((Decimal::from(99), Decimal::from(101)))
        );
        assert_eq!(
            StockMm::quote_prices(best_bid, best_ask, 6, 0),
            Some((Decimal::from(97), Decimal::from(103)))
        );
        assert_eq!(
            StockMm::quote_prices(best_bid, best_ask, 10, 0),
            Some((Decimal::from(95), Decimal::from(105)))
        );
    }

    #[test]
    fn timeout_close_quantity_is_normalized_to_market_precision() {
        let wire_quantity = Decimal::from_str_exact("0.0003759999999999779").unwrap();
        assert_eq!(
            wire_quantity.round_dp(6),
            Decimal::from_str_exact("0.000376").unwrap()
        );
        let wire_quantity = Decimal::from_str_exact("0.0003770000000000000022100377").unwrap();
        assert_eq!(
            wire_quantity.round_dp(6),
            Decimal::from_str_exact("0.000377").unwrap()
        );
    }
}
