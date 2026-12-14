use std::{path::Path, time::Duration};

use extrema_infra::prelude::*;
use lighter_stock_mm::arch::stock_mm_module::StockMm;
use perp_dex::prelude::*;

#[tokio::main]
async fn main() -> InfraResult<()> {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("rustls provider");
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let path = std::env::args_os().nth(1).unwrap_or_else(|| {
        if Path::new("strategy_config.toml").exists() {
            "strategy_config.toml".into()
        } else {
            "strategy_config.toml.example".into()
        }
    });
    let strategy = StockMm::from_file(path).map_err(InfraError::Msg)?;
    let cfg = strategy.config.clone();
    let mut builder = EnvBuilder::new()
        .with_ws_decoder(LighterWs)
        .with_task(WsTaskInfo {
            market: LIGHTER,
            ws_channel: WsChannel::Lob(None),
            filter_channels: false,
            chunk: 1,
            task_base_id: Some(10),
        });
    if cfg.dynamic.is_some() {
        builder = builder
            .with_task(WsTaskInfo {
                market: LIGHTER,
                ws_channel: WsChannel::Trades(None),
                filter_channels: false,
                chunk: 1,
                task_base_id: Some(14),
            })
            .with_task(AltTaskInfo {
                alt_task_type: AltTaskType::TimeScheduler(Duration::from_secs(1)),
                chunk: 1,
                task_base_id: Some(22),
            });
    }
    if cfg.private_streams {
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
            alt_task_type: AltTaskType::TimeScheduler(Duration::from_secs(
                cfg.health_interval_sec.max(1),
            )),
            chunk: 1,
            task_base_id: Some(20),
        })
        .with_task(AltTaskInfo {
            alt_task_type: AltTaskType::TimeScheduler(Duration::from_secs(
                cfg.reconcile_interval_sec.max(1),
            )),
            chunk: 1,
            task_base_id: Some(21),
        })
        .with_strategy_module(strategy)
        .build()?;
    if cfg.run_seconds == 0 {
        env.execute().await;
    } else {
        tokio::select! { _ = env.execute() => {}, _ = tokio::time::sleep(Duration::from_secs(cfg.run_seconds)) => {} }
    }
    Ok(())
}
