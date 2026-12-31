use std::sync::Arc;

use extrema_infra::{arch::market_assets::api_general::get_micros_timestamp, prelude::*};
use perp_dex::prelude::*;
use rust_decimal::Decimal;
use tracing::{info, warn};

use super::{
    base::{StockMm, decimal},
    state::{AccountEvent, BookKind, BookLevel, Fill, MarketEvent, Side},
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
                },
                Err(error) => warn!(?error, "market metadata validation failed"),
            },
            Err(error) => warn!(?error, "market scale initialization failed"),
        }
        if self.config.private_streams {
            self.cli.init_api_key();
            if self.cli.auth.is_some() {
                self.check_zero_fee_tier().await;
                self.reconcile_private_state().await;
                if self.config.dynamic.is_none() {
                    self.rebuild_quote_layers(Self::PAIR_TIMEOUT_US, get_micros_timestamp());
                }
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
        self.dynamic_stream_reset(msg.task_id);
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
        if self.config.dynamic.is_some() {
            self.dynamic_book(get_micros_timestamp()).await;
        } else {
            self.quote_missing_layers().await;
        }
    }

    async fn on_trade(&mut self, msg: InfraMsg<Vec<WsTrade>>) {
        let now = get_micros_timestamp();
        let mut trades: Vec<_> = msg.data.iter().collect();
        trades.sort_unstable_by_key(|trade| trade.trade_id);
        for trade in trades {
            self.dynamic_trade(trade, now);
        }
        self.keepalive_frame(msg.task_id).await;
    }

    async fn on_acc_order(&mut self, msg: InfraMsg<Vec<WsAccOrder>>) {
        let mut execution_reported = false;
        for order in msg.data.iter() {
            if self.config.dynamic.is_some() && !self.config.instruments.contains(&order.inst) {
                continue;
            }
            let Some(id) = order
                .cli_order_id
                .as_deref()
                .and_then(|v| v.parse::<u64>().ok())
            else {
                continue;
            };
            if self.config.dynamic.is_some() && !self.engine.orders.contains_key(&id) {
                if matches!(
                    order.status,
                    OrderStatus::Live | OrderStatus::PartiallyFilled
                ) {
                    self.private_ready = false;
                    warn!(client_id = id, "untracked live US100 order");
                }
                continue;
            }
            if self.config.dynamic.is_some() && order.order_id.as_deref().is_none_or(str::is_empty)
            {
                continue;
            }
            let phase = Self::dynamic_phase(order.status.clone());
            if let Err(error) = self.record(AccountEvent::OrderUpdated {
                client_id: id,
                exchange_id: order.order_id.clone().unwrap_or_default(),
                phase,
                cumulative_filled: decimal(order.filled_size),
                timestamp_us: order.timestamp,
            }) {
                warn!(?error, client_id = id, "order reconciliation rejected");
                if self.config.dynamic.is_some() {
                    self.private_ready = false;
                }
            } else if self.config.dynamic.is_some() {
                execution_reported |= order.filled_size > 0.0;
                self.dynamic_order_seen(id, false);
            }
        }
        if self.config.dynamic.is_none() {
            self.recover_canceled_round().await;
        }
        if execution_reported {
            self.dynamic_fill_tick(get_micros_timestamp()).await;
        }
        self.keepalive_frame(11).await;
        if self.config.dynamic.is_none() {
            self.finish_completed_layers().await;
        }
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
        let fills_before = self.engine.fills.len();
        for raw in msg.data.iter() {
            let Ok(frame) = serde_json::from_str::<WsAccountTradesLighter>(&raw.raw_json) else {
                continue;
            };
            for fill in frame.into_fills(account) {
                if self.config.dynamic.is_some() && !self.config.instruments.contains(&fill.inst) {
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
                    if self.config.dynamic.is_some() {
                        self.private_ready = false;
                    }
                }
            }
        }
        if self.config.dynamic.is_none() {
            self.recover_canceled_round().await;
        } else if self.engine.fills.len() > fills_before {
            self.dynamic_fill_tick(get_micros_timestamp()).await;
        }
        self.keepalive_frame(msg.task_id).await;
        if self.config.dynamic.is_none() {
            self.finish_completed_layers().await;
        }
    }

    async fn on_schedule(&mut self, msg: InfraMsg<AltScheduleEvent>) {
        match msg.task_id {
            20 => {
                info!(task_id = msg.task_id, metadata_ready = self.metadata_ready, private_ready = self.private_ready, zero_fee_ready = self.zero_fee_ready, metrics = ?self.engine.metrics(), "stock-perp skeleton health tick");
                for id in [10, 11, 12, 13, 14] {
                    self.keepalive_frame(id).await;
                }
                // Run timeout recovery from the fast health scheduler too.
                // This prevents an expired round from waiting on a delayed
                // reconciliation callback before its exposure is closed.
                if self.config.dynamic.is_none() {
                    self.manage_quote_timeouts().await;
                }
            },
            21 if self.config.dynamic.is_some() => {
                if self.config.private_streams {
                    self.reconcile_private_state().await;
                }
            },
            22 if self.config.dynamic.is_some() => self.dynamic_tick(get_micros_timestamp()).await,
            21 if self.config.private_streams => {
                self.reconcile_private_state().await;
                self.recover_canceled_round().await;
                self.manage_quote_timeouts().await;
                self.finish_completed_layers().await;
                self.quote_missing_layers().await;
            },
            21 => {
                self.recover_canceled_round().await;
                self.manage_quote_timeouts().await;
                self.finish_completed_layers().await;
                self.quote_missing_layers().await;
            },
            _ => {},
        }
    }
    async fn on_lagged(&mut self, key: TaskKey, skipped: u64) {
        self.stale = true;
        if self.config.dynamic.is_some() {
            self.dynamic_stream_reset(10);
            self.dynamic_stream_reset(11);
            self.dynamic_stream_reset(14);
        }
        warn!(
            ?key,
            skipped, "stream lagged; suppressing strategy decisions"
        );
    }
}
