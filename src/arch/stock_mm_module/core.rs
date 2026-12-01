use std::sync::Arc;

use extrema_infra::prelude::*;
use perp_dex::prelude::*;
use rust_decimal::Decimal;
use tracing::{info, warn};

use super::{
    base::StockMm,
    state::{AccountEvent, BookKind, BookLevel, Fill, MarketEvent, OrderPhase, Side},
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
                    self.metadata_ready = self.config.instruments.iter().all(|wanted| {
                        instruments
                            .iter()
                            .any(|i| &i.inst == wanted && i.state == InstrumentStatus::Live)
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
        self.keepalive_frame(11).await;
    }

    async fn on_acc_pos(&mut self, msg: InfraMsg<Vec<WsAccPosition>>) {
        for position in msg.data.iter() {
            self.observed_positions
                .insert(position.inst.clone(), decimal(position.size));
        }
        self.private_ready = self.positions_reconcile();
        if !self.private_ready {
            self.stale = true;
            warn!("position differs from journal; suppressing strategy decisions");
        }
        info!(
            positions = msg.data.len(),
            reconciled = self.private_ready,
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
        self.keepalive_frame(msg.task_id).await;
    }

    async fn on_schedule(&mut self, msg: InfraMsg<AltScheduleEvent>) {
        match msg.task_id {
            20 => {
                info!(task_id = msg.task_id, metadata_ready = self.metadata_ready, private_ready = self.private_ready, zero_fee_ready = self.zero_fee_ready, metrics = ?self.engine.metrics(), "stock-perp skeleton health tick");
                for id in [10, 11, 12, 13] {
                    self.keepalive_frame(id).await;
                }
            }
            21 if self.config.private_streams => self.reconcile_private_state().await,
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
                        if fill
                            .cli_order_id
                            .as_deref()
                            .and_then(|v| v.parse::<u64>().ok())
                            .is_none_or(|id| !self.engine.orders.contains_key(&id))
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
