//! Dry-run smoke test for the first three-layer pair design.
//!
//! This example fetches live public Lighter metadata and the order book through
//! `perp_dex`, plans 2/5/9 bps pairs locally, exercises the deterministic pair
//! accounting engine with synthetic zero-fee fills, and then runs the public
//! Extrema Infra WebSocket path for a short window. It never submits orders.

use std::{path::PathBuf, time::Duration};

use extrema_infra::{arch::market_assets::api_general::get_micros_timestamp, prelude::*};
use lighter_stock_mm::arch::stock_mm_module::{
    base::{Config, StockMm},
    state::{AccountEvent, BookKind, BookLevel, Engine, Fill, MarketEvent, OrderPhase, Side},
};
use perp_dex::prelude::*;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

const SPREADS_BPS: [Decimal; 3] = [
    Decimal::from_parts(2, 0, 0, false, 0),
    Decimal::from_parts(5, 0, 0, false, 0),
    Decimal::from_parts(9, 0, 0, false, 0),
];
const MIN_QUOTE_NOTIONAL: Decimal = Decimal::from_parts(10, 0, 0, false, 0);

#[derive(Debug, Clone)]
struct QuotePlan {
    spread_bps: Decimal,
    bid: Decimal,
    ask: Decimal,
    quantity: Decimal,
}

fn tick_unit(decimals: u32) -> Decimal {
    Decimal::new(1, decimals)
}

fn round_down(value: Decimal, decimals: u32) -> Decimal {
    let unit = tick_unit(decimals);
    (value / unit).floor() * unit
}

fn round_up(value: Decimal, decimals: u32) -> Decimal {
    let unit = tick_unit(decimals);
    (value / unit).ceil() * unit
}

fn quote_plan(
    best_bid: Decimal,
    best_ask: Decimal,
    spread_bps: Decimal,
    price_decimals: u32,
    size_decimals: u32,
) -> QuotePlan {
    let mid = (best_bid + best_ask) / Decimal::from(2);
    let half_spread = spread_bps / Decimal::from(20_000);
    let bid = round_down(mid * (Decimal::ONE - half_spread), price_decimals);
    let ask = round_up(mid * (Decimal::ONE + half_spread), price_decimals);
    let quantity = round_up(MIN_QUOTE_NOTIONAL / mid, size_decimals);
    QuotePlan {
        spread_bps,
        bid,
        ask,
        quantity,
    }
}

fn apply_pair_fill(
    engine: &mut Engine,
    pair_id: u64,
    client_id: u64,
    side: Side,
    instrument: &str,
    price: Decimal,
    timestamp_us: u64,
) -> Result<(), String> {
    engine.apply(&AccountEvent::OrderUpdated {
        client_id,
        exchange_id: format!("dry-exchange-{client_id}"),
        phase: OrderPhase::Filled,
        cumulative_filled: engine.pairs[&pair_id].target_quantity,
        timestamp_us,
    })?;
    engine.apply(&AccountEvent::Fill(Fill {
        instrument: instrument.into(),
        execution_id: format!("dry-fill-{client_id}"),
        exchange_order_id: format!("dry-exchange-{client_id}"),
        client_id: Some(client_id),
        side,
        quantity: engine.pairs[&pair_id].target_quantity,
        price,
        fee_quote: Decimal::ZERO,
        fee_raw: 0,
        timestamp_us,
    }))
}

fn exercise_pair_accounting(
    instrument: &str,
    best_bid: Decimal,
    best_ask: Decimal,
    plans: &[QuotePlan],
) -> Result<(), String> {
    let mut engine = Engine::default();
    engine.apply_market(&MarketEvent {
        instrument: instrument.into(),
        kind: BookKind::Snapshot,
        bids: vec![BookLevel {
            price: best_bid,
            quantity: Decimal::from(10),
            delete: false,
        }],
        asks: vec![BookLevel {
            price: best_ask,
            quantity: Decimal::from(10),
            delete: false,
        }],
        sequence_previous: None,
        sequence: Some(1),
        timestamp_us: 1,
    });

    for plan in plans {
        let pair_id = engine.next_pair_id();
        engine.apply(&AccountEvent::PairCreated {
            id: pair_id,
            instrument: instrument.into(),
            quantity: plan.quantity,
            spread_bps: plan.spread_bps.to_u32().unwrap_or_default(),
            timestamp_us: 2,
        })?;
        let bid_client_id = engine.next_client_order_id();
        engine.apply(&AccountEvent::OrderPlanned(
            lighter_stock_mm::arch::stock_mm_module::state::OrderAttempt {
                client_id: bid_client_id,
                pair_id,
                side: Side::Bid,
                quantity: plan.quantity,
                limit_price: plan.bid,
                exchange_id: None,
                phase: OrderPhase::Planned,
                updated_at_us: 2,
                reported_filled: Decimal::ZERO,
            },
        ))?;
        let ask_client_id = engine.next_client_order_id();
        engine.apply(&AccountEvent::OrderPlanned(
            lighter_stock_mm::arch::stock_mm_module::state::OrderAttempt {
                client_id: ask_client_id,
                pair_id,
                side: Side::Ask,
                quantity: plan.quantity,
                limit_price: plan.ask,
                exchange_id: None,
                phase: OrderPhase::Planned,
                updated_at_us: 2,
                reported_filled: Decimal::ZERO,
            },
        ))?;

        // Simulate the bid filling first and the ask closing the position.
        apply_pair_fill(
            &mut engine,
            pair_id,
            bid_client_id,
            Side::Bid,
            instrument,
            plan.bid,
            3,
        )?;
        apply_pair_fill(
            &mut engine,
            pair_id,
            ask_client_id,
            Side::Ask,
            instrument,
            plan.ask,
            4,
        )?;

        let pair = &engine.pairs[&pair_id];
        println!(
            "pair_id={pair_id} spread_bps={} bid_client_id={bid_client_id} ask_client_id={ask_client_id} bid_exchange_id=dry-exchange-{bid_client_id} ask_exchange_id=dry-exchange-{ask_client_id} quantity={} realized_pnl={:?} unmatched_exposure={}",
            plan.spread_bps,
            plan.quantity,
            pair.realized_pair_pnl(),
            pair.unmatched_exposure(),
        );
        assert!(pair.complete());
        assert_eq!(pair.unmatched_exposure(), Decimal::ZERO);
        assert!(
            pair.realized_pair_pnl()
                .is_some_and(|pnl| pnl > Decimal::ZERO)
        );
    }
    Ok(())
}

async fn run_ws_smoke(instrument: &str, private_streams: bool) -> InfraResult<()> {
    let journal_path: PathBuf = std::env::temp_dir().join(format!(
        "lighter-stock-mm-smoke-{}.jsonl",
        get_micros_timestamp()
    ));
    let strategy = StockMm::new(Config {
        instruments: vec![instrument.to_owned()],
        quote_spreads_ticks: vec![2, 6, 10],
        private_streams,
        live_order_submission: false,
        journal_path: journal_path.to_string_lossy().into_owned(),
        health_interval_sec: 1,
        reconcile_interval_sec: 30,
        run_seconds: 0,
        dynamic: None,
    })
    .map_err(InfraError::Msg)?;
    let mut builder = EnvBuilder::new()
        .with_ws_decoder(LighterWs)
        .with_task(WsTaskInfo {
            market: LIGHTER,
            ws_channel: WsChannel::Lob(None),
            filter_channels: false,
            chunk: 1,
            task_base_id: Some(10),
        });
    if private_streams {
        builder = builder
            .with_task(WsTaskInfo {
                market: LIGHTER,
                ws_channel: WsChannel::AccountOrders,
                filter_channels: false,
                chunk: 1,
                task_base_id: Some(11),
            })
            .with_task(WsTaskInfo {
                market: LIGHTER,
                ws_channel: WsChannel::AccountPositions,
                filter_channels: false,
                chunk: 1,
                task_base_id: Some(12),
            })
            .with_task(WsTaskInfo {
                market: LIGHTER,
                ws_channel: WsChannel::Other(LIGHTER_WS_ACCOUNT_TRADES.into()),
                filter_channels: false,
                chunk: 1,
                task_base_id: Some(13),
            });
    }
    let env = builder
        .with_task(AltTaskInfo {
            alt_task_type: AltTaskType::TimeScheduler(Duration::from_secs(1)),
            chunk: 1,
            task_base_id: Some(20),
        })
        .with_strategy_module(strategy)
        .build()?;
    let _ = tokio::time::timeout(Duration::from_secs(8), env.execute()).await;
    let _ = std::fs::remove_file(journal_path);
    println!(
        "{} websocket smoke completed for instrument={instrument}",
        if private_streams {
            "private/public"
        } else {
            "public"
        }
    );
    Ok(())
}

#[tokio::main]
async fn main() -> InfraResult<()> {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("rustls provider");
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let instrument = std::env::args().nth(1).unwrap_or_else(|| "@181".into());
    let mut cli = LighterCli::default();
    cli.init_market_scales().await?;
    let market_id = cli_to_lighter_market_id(&instrument)?;
    let scale = cli.market_scale(market_id)?;
    let metadata = cli
        .get_instrument_info(InstrumentType::Perpetual)
        .await?
        .into_iter()
        .find(|info| info.inst == instrument)
        .ok_or_else(|| InfraError::Msg(format!("missing Lighter metadata for {instrument}")))?;
    let book = cli
        .get_orderbook(&instrument, InstrumentType::Perpetual, 5)
        .await?;
    let best_bid = book
        .bids
        .first()
        .map(|level| Decimal::try_from(level.0).unwrap_or_default())
        .ok_or_else(|| InfraError::Msg("missing best bid".into()))?;
    let best_ask = book
        .asks
        .first()
        .map(|level| Decimal::try_from(level.0).unwrap_or_default())
        .ok_or_else(|| InfraError::Msg("missing best ask".into()))?;
    println!(
        "metadata instrument={} code={:?} state={:?} market_id={} price_decimals={} size_decimals={} best_bid={} best_ask={}",
        metadata.inst,
        metadata.inst_code,
        metadata.state,
        market_id,
        scale.price_decimals,
        scale.size_decimals,
        best_bid,
        best_ask,
    );

    let plans = SPREADS_BPS
        .iter()
        .copied()
        .map(|spread| {
            quote_plan(
                best_bid,
                best_ask,
                spread,
                scale.price_decimals,
                scale.size_decimals,
            )
        })
        .collect::<Vec<_>>();
    for plan in &plans {
        println!(
            "planned spread_bps={} bid={} ask={} quantity={} notional≈{} exchange_order_ids=pending_until_ack",
            plan.spread_bps,
            plan.bid,
            plan.ask,
            plan.quantity,
            plan.quantity * ((plan.bid + plan.ask) / Decimal::from(2)),
        );
    }

    exercise_pair_accounting(&instrument, best_bid, best_ask, &plans).map_err(InfraError::Msg)?;
    let private_streams = std::env::var("LIGHTER_SMOKE_PRIVATE")
        .ok()
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "TRUE"));
    run_ws_smoke(&instrument, private_streams).await?;
    Ok(())
}
