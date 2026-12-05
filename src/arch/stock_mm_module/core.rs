use std::sync::Arc;

use extrema_infra::{
    arch::market_assets::api_general::{CancelOrderParams, OrderParams, get_micros_timestamp},
    prelude::*,
};
use perp_dex::prelude::*;
use rust_decimal::Decimal;
use tracing::{info, warn};

use super::{
    base::{QuoteLayerState, StockMm},
    state::{AccountEvent, BookKind, BookLevel, Fill, MarketEvent, OrderAttempt, OrderPhase, Side},
};

impl Strategy for StockMm {
    async fn initialize(&mut self) {
        match self.cli.init_market_scales().await {
            Ok(()) => match self
                .cli
                .get_instrument_info(InstrumentType::Perpetual)
                .await
            {
                Ok(instruments) => {
                    self.instrument_info = instruments
                        .iter()
                        .filter(|i| {
                            self.config
                                .instruments
                                .iter()
                                .any(|wanted| wanted == &i.inst)
                        })
                        .cloned()
                        .map(|i| (i.inst.clone(), i))
                        .collect();
                    self.metadata_ready = self.config.instruments.iter().all(|wanted| {
                        self.instrument_info
                            .get(wanted)
                            .is_some_and(|i| i.state == InstrumentStatus::Live)
                    })
                }
                Err(error) => warn!(?error, "market metadata validation failed"),
            },
            Err(error) => warn!(?error, "market scale initialization failed"),
        }
        if self.config.private_streams {
            self.cli.init_api_key();
            if self.cli.auth.is_some() {
                self.check_zero_fee_tier().await;
                self.reconcile_private_state().await;
                self.rebuild_quote_layers(Self::PAIR_TIMEOUT_US, get_micros_timestamp());
            } else {
                warn!("private API authentication unavailable; account is not execution-ready");
            }
        }
        info!(instruments = ?self.config.instruments, live = self.config.live_order_submission, metadata_ready = self.metadata_ready, private_ready = self.private_ready, zero_fee_ready = self.zero_fee_ready, pairs = self.engine.pairs.len(), "Lighter stock-perp skeleton initialized");
    }

    fn strategy_name(&self) -> &'static str {
        "LighterStockMm"
    }
}

impl CommandEmitter for StockMm {
    fn command_init(&mut self, registry: Arc<CommandRegistry>) {
        self.command_registry = registry;
    }
    fn command_registry(&self) -> Arc<CommandRegistry> {
        self.command_registry.clone()
    }
}

impl EventHandler for StockMm {
    async fn on_ws_event(&mut self, msg: InfraMsg<WsTaskInfo>) {
        let channel = &msg.data.ws_channel;
        let connect = if matches!(
            channel,
            WsChannel::AccountOrders | WsChannel::AccountPositions | WsChannel::Other(_)
        ) && self.config.private_streams
        {
            self.cli.get_private_connect_msg(channel).await
        } else {
            self.cli.get_public_connect_msg(channel).await
        };
        let Ok(url) = connect else {
            warn!(
                task_id = msg.task_id,
                ?channel,
                "Lighter connect message unavailable"
            );
            return;
        };
        let Some(handle) = self.find_ws_handle(channel, msg.task_id) else {
            return;
        };
        if let Err(error) = handle
            .send_command(
                TaskCommand::WsConnect {
                    msg: url,
                    ack: AckHandle::none(),
                },
                None,
            )
            .await
        {
            warn!(?error, "Lighter websocket connect failed");
            return;
        }
        let sub = if matches!(
            channel,
            WsChannel::AccountOrders | WsChannel::AccountPositions | WsChannel::Other(_)
        ) && self.config.private_streams
        {
            self.cli.get_private_sub_msg(channel).await
        } else {
            self.cli
                .get_public_sub_msg(channel, Some(&self.config.instruments))
                .await
        };
        if let Ok(msg) = sub {
            let _ = handle
                .send_command(
                    TaskCommand::WsMessage {
                        msg,
                        ack: AckHandle::none(),
                    },
                    None,
                )
                .await;
        }
    }

    async fn on_lob(&mut self, msg: InfraMsg<Vec<WsLob>>) {
        for event in msg.data.iter() {
            self.engine.apply_market(&MarketEvent {
                instrument: event.inst.clone(),
                kind: match event.event {
                    LobEventKind::Snapshot => BookKind::Snapshot,
                    LobEventKind::Incremental => BookKind::Incremental,
                    LobEventKind::Bbo => BookKind::Bbo,
                    LobEventKind::Heartbeat => BookKind::Heartbeat,
                },
                bids: event
                    .bids
                    .iter()
                    .map(|level| BookLevel {
                        price: decimal(level.price),
                        quantity: decimal(level.size),
                        delete: matches!(level.action, LobLevelAction::Delete),
                    })
                    .collect(),
                asks: event
                    .asks
                    .iter()
                    .map(|level| BookLevel {
                        price: decimal(level.price),
                        quantity: decimal(level.size),
                        delete: matches!(level.action, LobLevelAction::Delete),
                    })
                    .collect(),
                sequence_previous: event.seq.as_ref().and_then(|sequence| sequence.prev),
                sequence: event.seq.as_ref().and_then(|sequence| sequence.last),
                timestamp_us: event.timestamp,
            });
        }
        self.stale = self
            .engine
            .books
            .values()
            .any(|book| book.stale || !book.initialized)
            || self
                .config
                .instruments
                .iter()
                .any(|inst| !self.engine.books.contains_key(inst));
        self.keepalive_frame(10).await;
        self.quote_missing_layers().await;
    }

    async fn on_acc_order(&mut self, msg: InfraMsg<Vec<WsAccOrder>>) {
        for order in msg.data.iter() {
            let Some(id) = order
                .cli_order_id
                .as_deref()
                .and_then(|v| v.parse::<u64>().ok())
            else {
                continue;
            };
            let phase = match order.status {
                OrderStatus::Live => OrderPhase::Live,
                OrderStatus::PartiallyFilled => OrderPhase::Partial,
                OrderStatus::Filled => OrderPhase::Filled,
                OrderStatus::Canceled | OrderStatus::Expired => OrderPhase::Canceled,
                OrderStatus::Rejected => OrderPhase::Rejected,
                _ => OrderPhase::Unknown,
            };
            if let Err(error) = self.record(AccountEvent::OrderUpdated {
                client_id: id,
                exchange_id: order.order_id.clone().unwrap_or_default(),
                phase,
                cumulative_filled: decimal(order.filled_size),
                timestamp_us: order.timestamp,
            }) {
                warn!(?error, client_id = id, "order reconciliation rejected");
            }
        }
        self.recover_canceled_round().await;
        self.keepalive_frame(11).await;
        self.finish_completed_layers().await;
    }

    async fn on_acc_pos(&mut self, msg: InfraMsg<Vec<WsAccPosition>>) {
        // Position frames can be empty/partial while Lighter is publishing a
        // snapshot. Keep the last REST-reconciled values until a concrete
        // position update arrives; scheduler 21 performs the authoritative
        // full REST reconciliation and clears flat positions.
        for position in msg.data.iter() {
            self.observed_positions
                .insert(position.inst.clone(), decimal(position.size));
        }
        // Position frames can race the account-trade/order frames that explain
        // the same fill. REST reconciliation on scheduler 21 is authoritative
        // for the readiness gate; do not fail-closed on a transient WS delta.
        if !self.positions_reconcile() {
            warn!("position differs from journal; waiting for REST reconciliation");
        }
        info!(
            positions = msg.data.len(),
            reconciled = self.positions_reconcile(),
            "position stream update"
        );
        self.keepalive_frame(12).await;
    }

    async fn on_ws_other(&mut self, msg: InfraMsg<Vec<WsOtherMessage>>) {
        if !self.config.private_streams {
            return;
        }
        let account = self.cli.auth.as_ref().map_or(0, |a| a.account_index);
        for raw in msg.data.iter() {
            let Ok(frame) = serde_json::from_str::<WsAccountTradesLighter>(&raw.raw_json) else {
                continue;
            };
            for fill in frame.into_fills(account) {
                let side = if fill.side == OrderSide::BUY {
                    Side::Bid
                } else {
                    Side::Ask
                };
                let event = AccountEvent::Fill(Fill {
                    instrument: fill.inst,
                    execution_id: fill.trade_id.to_string(),
                    exchange_order_id: fill.order_id,
                    client_id: fill.cli_order_id.and_then(|id| id.parse().ok()),
                    side,
                    quantity: decimal(fill.size),
                    price: decimal(fill.price),
                    fee_quote: Decimal::ZERO,
                    fee_raw: fill.fee_raw,
                    timestamp_us: fill.timestamp,
                });
                if let Err(error) = self.record(event) {
                    warn!(?error, "fill rejected");
                }
            }
        }
        self.recover_canceled_round().await;
        self.keepalive_frame(msg.task_id).await;
        self.finish_completed_layers().await;
    }

    async fn on_schedule(&mut self, msg: InfraMsg<AltScheduleEvent>) {
        match msg.task_id {
            20 => {
                info!(task_id = msg.task_id, metadata_ready = self.metadata_ready, private_ready = self.private_ready, zero_fee_ready = self.zero_fee_ready, metrics = ?self.engine.metrics(), "stock-perp skeleton health tick");
                for id in [10, 11, 12, 13] {
                    self.keepalive_frame(id).await;
                }
                // Run timeout recovery from the fast health scheduler too.
                // This prevents an expired round from waiting on a delayed
                // reconciliation callback before its exposure is closed.
                self.manage_quote_timeouts().await;
            }
            21 if self.config.private_streams => {
                self.reconcile_private_state().await;
                self.recover_canceled_round().await;
                self.manage_quote_timeouts().await;
                self.finish_completed_layers().await;
                self.quote_missing_layers().await;
            }
            21 => {
                self.recover_canceled_round().await;
                self.manage_quote_timeouts().await;
                self.finish_completed_layers().await;
                self.quote_missing_layers().await;
            }
            _ => {}
        }
    }
    async fn on_lagged(&mut self, key: TaskKey, skipped: u64) {
        self.stale = true;
        warn!(
            ?key,
            skipped, "stream lagged; suppressing strategy decisions"
        );
    }
}

impl StockMm {
    const PAIR_TIMEOUT_US: u64 = 15 * 60 * 1_000_000;
    const MIN_QUOTE_NOTIONAL: Decimal = Decimal::from_parts(10, 0, 0, false, 0);

    fn decimal_unit(decimals: u32) -> Decimal {
        Decimal::new(1, decimals)
    }

    fn round_down(value: Decimal, decimals: u32) -> Decimal {
        let unit = Self::decimal_unit(decimals);
        (value / unit).floor() * unit
    }

    fn round_up(value: Decimal, decimals: u32) -> Decimal {
        let unit = Self::decimal_unit(decimals);
        (value / unit).ceil() * unit
    }

    fn quote_prices(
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

    fn quote_quantity(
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

    fn active_attempts(&self, pair_id: u64) -> Vec<OrderAttempt> {
        self.engine
            .orders
            .values()
            .filter(|order| order.pair_id == pair_id && !order.phase.terminal())
            .cloned()
            .collect()
    }

    async fn quote_missing_layers(&mut self) {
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
                    }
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
                    }
                }
            }
        }
    }

    async fn finish_completed_layers(&mut self) {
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
    async fn recover_canceled_round(&mut self) {
        if !self.config.live_order_submission || self.round_closing {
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

    async fn manage_quote_timeouts(&mut self) {
        if !self.config.live_order_submission {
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

    async fn try_submit_close(&mut self, pair_id: u64) {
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

    async fn keepalive_frame(&mut self, task_id: u64) {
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

    async fn reconcile_private_state(&mut self) {
        self.check_zero_fee_tier().await;
        let instruments = self.config.instruments.clone();
        let mut positions = std::collections::BTreeMap::new();
        let mut okay = true;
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
                }
                Err(error) => {
                    okay = false;
                    warn!(inst, ?error, "open-order reconciliation failed");
                }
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
                        // Lighter's recent-fill endpoint can include older
                        // executions after a journal reset. Client IDs are
                        // local and may be reused, so reject fills that predate
                        // the current order's first exchange update.
                        if fill.timestamp < order.updated_at_us {
                            continue;
                        }
                        // WS order/fill events are authoritative. A REST
                        // replay with a different exchange order identity is
                        // stale or from a reused local client ID; ignore it
                        // instead of putting the strategy into fail-closed
                        // reconciliation.
                        if order
                            .exchange_id
                            .as_deref()
                            .is_some_and(|known| known != fill.order_id)
                        {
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
                }
                Err(error) => {
                    okay = false;
                    warn!(inst, ?error, "recent fill reconciliation failed");
                }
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
            }
            Err(error) => {
                okay = false;
                warn!(?error, "position reconciliation failed");
            }
        }
        self.private_ready = okay
            && self.zero_fee_ready
            && self.positions_reconcile()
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

    async fn check_zero_fee_tier(&mut self) {
        match self.cli.get_account_limits().await {
            Ok(limits) => {
                self.zero_fee_ready =
                    limits.current_maker_fee_tick == 0 && limits.current_taker_fee_tick == 0;
                if self.zero_fee_ready {
                    info!(tier = %limits.user_tier, "Lighter account reports zero maker and taker fees");
                } else {
                    self.stale = true;
                    warn!(tier = %limits.user_tier, maker_fee_tick = limits.current_maker_fee_tick, taker_fee_tick = limits.current_taker_fee_tick, "nonzero Lighter fee tier; fail-closed");
                }
            }
            Err(error) => {
                self.zero_fee_ready = false;
                self.stale = true;
                warn!(?error, "could not verify Lighter fee tier; fail-closed");
            }
        }
    }

    fn positions_reconcile(&self) -> bool {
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

fn decimal(value: f64) -> rust_decimal::Decimal {
    rust_decimal::Decimal::from_f64_retain(value).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::StockMm;
    use rust_decimal::Decimal;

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
